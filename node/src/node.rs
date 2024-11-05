//!This modulo Creates the node, initialize the neighbors , replicators,
//! and data from the csv
//! also start the 8 threads like start_heartbear_increment, start_gossip
//! discover_node, etc

use std::{
    collections::{HashMap, HashSet},
    env,
    fs::File,
    io::{self, BufRead, BufReader, Error, ErrorKind::InvalidData, Read, Write},
    net::{TcpListener, TcpStream},
    sync::{
        mpsc::{channel, Sender},
        Arc, Mutex, MutexGuard,
    },
    thread,
    time::{Duration, Instant},
};

use lib::hash::hashing;
use lib::protocols::{
    gossip_digest::GossipDigest,
    gossip_protocol::{
        handle_ack2_message, handle_ack_message, process_gossip, send_syn_to_random_nodes,
        serialize_gossip_digest,
    },
    native_protocol::{handle_error, handle_startup, process_query_result, Frame, OpCode},
};
use lib::utils_node::{
    generate_rand_neighbors, initialize_replicators, initilize_node_information, replace_neighbors,
};
use lib::{
    cql::execute::execute_query,
    cql::parser::{
        add_id_to_table_name, clear_data, extract_table_name, extract_unique_column_values,
        extract_values_from_condition, extract_values_insert, extract_where_clause, parser,
        prepare_query_for_parser, query_to_select,
    },
};
use rand::Rng;

// Type para simplificar los tipos complejos
type GossipMap = HashMap<String, GossipDigest>;
type GossipGuard<'a> = MutexGuard<'a, GossipMap>;
type GossipArc = Arc<Mutex<GossipMap>>;

const BASE_PORT: usize = 8000;
static BASE_IP_ADDRESS: &str = "127.0.0.1";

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
    replicator_nodes: Arc<Mutex<HashMap<String, Vec<String>>>>,
}

#[derive(Debug)]
struct Record {
    values: Vec<String>,
    last_updated: u64,
}

impl Node {
    /// Creates a new `Node` instance, attempting to connect to the specified port.
    ///
    /// # Arguments
    /// * `id` - The id to generate the port number according to 8000 + id
    ///
    /// # Returns
    /// Returns a Node initialize and functional with its neighbors and replicators

    pub fn new(id: String) -> Result<Self, Error> {
        if id.parse::<usize>().is_err() {
            return Err(Error::new(InvalidData, "Node id is not valid"));
        }
        let (listener, node_information_for_gossip) = initilize_node_information(&id)?;
        let (message_sender, _) = channel();
        let mut initial_neighbors = Vec::new();
        let is_seed_node: bool = id == "1";
        let mut node_connections = HashMap::new();
        for i in 1..=8 {
            node_connections.insert(i.to_string(), Vec::new());
        }
        Self::initialize_neighbors(
            is_seed_node,
            &mut initial_neighbors,
            &id,
            &mut node_connections,
        )?;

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

    fn initialize_neighbors(
        is_seed_node: bool,
        initial_neighbors: &mut Vec<String>,
        id: &String,
        node_connections: &mut HashMap<String, Vec<String>>,
    ) -> io::Result<()> {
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
                    && Self::can_add_connection(&*node_connections, &rand)
                {
                    initial_neighbors.push(rand.clone());

                    if let Some(connections) = node_connections.get_mut(id) {
                        connections.push(rand.clone());
                    }

                    if let Some(connections) = node_connections.get_mut(&rand) {
                        connections.push(id.clone());
                    }
                }
            }
        }
        Ok(())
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
                        Ok(Frame {
                            opcode: OpCode::Error,
                            body,
                            ..
                        }) => {
                            let error_message = String::from_utf8_lossy(&body);
                            println!("Error executing query {}: {}", index + 1, error_message);
                        }
                        _ => println!("Unexpected response from query {} execution", index + 1),
                    }
                }
                Err(e) => println!("Error reading line {}: {}", index + 1, e),
            }
        }
        println!("Finished processing all queries");
        Ok(())
    }

    fn can_add_connection(node_connections: &HashMap<String, Vec<String>>, node_id: &str) -> bool {
        node_connections
            .get(node_id)
            .map_or(true, |connections| connections.len() < 2)
    }

    /// Starts node, exchanges information with nodes and prints the information
    /// about the node and the other nodes that it knows about.
    /// Changes the neighbors each twenty.
    /// It is the central function.
    pub fn run(&self) -> io::Result<()> {
        self.start_heartbeat_increment()?;
        self.start_gossip()?;
        self.start_discovery()?;
        self.start_periodic_print()?;
        self.start_sampling()?;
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
                            if Self::handle_connection(
                                stream,
                                &gossip_digest,
                                &id,
                                &sender,
                                &replicator_nodes,
                            )
                            .is_err()
                            {}
                        });
                    }
                    Err(e) => eprintln!("Error accepting connection: {}", e),
                }
            }
        });
        Ok(())
    }

    fn start_heartbeat_increment(&self) -> io::Result<()> {
        let gossip_digest: Arc<Mutex<HashMap<String, GossipDigest>>> =
            Arc::clone(&self.gossip_digest);
        let id: Arc<String> = Arc::clone(&self.id);

        thread::spawn(move || -> io::Result<()> {
            loop {
                thread::sleep(Duration::from_secs(1));
                let mut gossip_digest_guard: MutexGuard<'_, HashMap<String, GossipDigest>> =
                    gossip_digest.lock().map_err(|e| {
                        io::Error::new(io::ErrorKind::Other, format!("Lock error: {:?}", e))
                    })?;

                if let Some(current_node_digest) = gossip_digest_guard.get_mut(&*id) {
                    current_node_digest.heartbeat_state.version += 1;
                    current_node_digest.last_updated = Instant::now();
                }
            }
        });

        Ok(())
    }

    fn start_gossip(&self) -> io::Result<()> {
        let gossip_digest = Arc::clone(&self.gossip_digest);
        let id = Arc::clone(&self.id);
        let neighbors = Arc::clone(&self.neighbors);
        thread::spawn(move || loop {
            thread::sleep(Duration::from_secs(1));
            let _ = send_syn_to_random_nodes(&gossip_digest, &id, &neighbors);
        });
        Ok(())
    }

    fn start_discovery(&self) -> io::Result<()> {
        let gossip_digest: Arc<Mutex<HashMap<String, GossipDigest>>> =
            Arc::clone(&self.gossip_digest);
        let id: Arc<String> = Arc::clone(&self.id);
        let neighbors = Arc::clone(&self.neighbors);
        let node_connections = Arc::clone(&self.node_connections);

        thread::spawn(move || -> io::Result<()> {
            loop {
                thread::sleep(Duration::from_secs(1));
                Self::discover_nodes(&neighbors, &gossip_digest, &id, &node_connections)?;
            }
        });
        Ok(())
    }

    fn start_periodic_print(&self) -> io::Result<()> {
        let gossip_digest = Arc::clone(&self.gossip_digest);
        let id = Arc::clone(&self.id);
        let is_seed_node = self.is_seed_node;
        let neighbors = Arc::clone(&self.neighbors);

        thread::spawn(move || -> io::Result<()> {
            loop {
                thread::sleep(Duration::from_secs(3));
                Self::print_state(&gossip_digest, &id, is_seed_node, &neighbors)?;
            }
        });
        Ok(())
    }

    fn start_sampling(&self) -> io::Result<()> {
        let neighbors = Arc::clone(&self.neighbors);
        let id = Arc::clone(&self.id);
        let node_connections = Arc::clone(&self.node_connections);
        let is_seed_node = self.is_seed_node;
        thread::spawn(move || -> io::Result<()> {
            let mut rng = rand::thread_rng();
            loop {
                thread::sleep(Duration::from_secs(20));
                if is_seed_node {
                    continue; // el nodo semilla (1) no actualiza sus vecinos, tiene a todos
                }
                let neighbors_guard = neighbors.lock().map_err(|e| {
                    io::Error::new(io::ErrorKind::Other, format!("Lock error: {:?}", e))
                })?;
                let node_connections_guard = node_connections.lock().map_err(|e| {
                    io::Error::new(io::ErrorKind::Other, format!("Lock error: {:?}", e))
                })?;
                let current_neighbors: HashSet<String> = neighbors_guard.iter().cloned().collect(); // los vecinos hasta el momento
                let new_neighbors = generate_rand_neighbors(&mut rng, &id, current_neighbors); // dos vecinos nuevos random
                let replaceable_neighbors: Vec<String> = neighbors_guard // elijo que vecinos switchear
                    .iter()
                    .filter(|&n| *n != *id && *n != "1")
                    .cloned()
                    .collect();
                replace_neighbors(
                    replaceable_neighbors,
                    new_neighbors,
                    neighbors_guard,
                    node_connections_guard,
                    &id,
                );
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

        // conexión de cliente

        if let Ok(frame) = Frame::from_reader(&mut &buffer[..size]) {
            Self::handle_client_connection(&mut stream, Arc::clone(replicator_nodes), frame, id)
        } else {
            // conexión de nodo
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
                Self::handle_client_query(&initial_frame.body, Arc::clone(&replicator_nodes), id)?
            }
            _ => handle_error("Unexpected OpCode"),
        };
        stream.write_all(&response.to_bytes())?;
        loop {
            let frame = Frame::from_reader(stream)?;
            let response = match frame.opcode {
                OpCode::Query => {
                    Self::handle_client_query(&frame.body, Arc::clone(&replicator_nodes), id)?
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

    pub fn handle_client_query(
        body: &[u8],
        rep_nodes: Arc<Mutex<HashMap<String, Vec<String>>>>,
        id: &String,
    ) -> io::Result<Frame> {
        let query_length = i32::from_be_bytes([body[0], body[1], body[2], body[3]]) as usize;
        if body.len() < 4 + query_length {
            return Ok(Frame::new(OpCode::Error, b"Query incomplete".to_vec()));
        }
        let query = String::from_utf8_lossy(&body[4..4 + query_length]).to_string();

        let mut table_type = 1;
        if query.contains("origin") {
            table_type = 0;
        }
        if query.contains("SELECT") {
            let condition = extract_where_clause(&query);
            let values = extract_values_from_condition(&condition);
            let (_, primary_data) = Self::execute_select(&query, &values, &rep_nodes, table_type)?;

            let rep_nodes_copy = Arc::clone(&rep_nodes);
            let query_clone = query.to_string();
            let id_hash = hashing(values.join("/"));

            Self::handle_read_repair(
                primary_data,
                &rep_nodes_copy,
                id_hash,
                &query_clone,
                table_type,
            )?;

            let (result, _) = Self::execute_select(&query, &values, &rep_nodes, table_type)?;
            Ok(result)
        } else if query.contains("INSERT") {
            let mut frame = Frame::new(OpCode::Error, b"Error executing insert".to_vec());
            if let Ok(Some(frame_)) = Self::execute_insert(&query, &rep_nodes, id, 0) {
                //uno para la tabla de origin
                frame = frame_
            }
            Self::execute_insert(&query, &rep_nodes, id, 1)?; //uno para la tabla de destiny
            Ok(frame)
        } else if query.contains("CREATE TABLE") {
            let frame = Self::execute_create(&query, id);
            Ok(frame)
        } else if query.contains("DELETE") {
            if !query.contains("WHERE") {
                return Self::clear_db(id, &query, &rep_nodes);
            }
            let mut frame = Frame::new(OpCode::Error, b"Error executing delete".to_vec());
            let condition = extract_where_clause(&query);
            let mut values = extract_values_from_condition(&condition);
            Self::look_for_register(&query, &mut values, &rep_nodes, table_type)?;
            if let Ok(Some(frame_)) = Self::execute_delete(&query, &rep_nodes, id, &values, 0) {
                frame = frame_
            }
            if let Ok(Some(frame_)) = Self::execute_delete(&query, &rep_nodes, id, &values, 1) {
                frame = frame_
            }
            Ok(frame)
        } else if query.contains("UPDATE") {
            let mut frame = Frame::new(OpCode::Error, b"Error executing insert".to_vec());
            let condition = extract_where_clause(&query);
            let mut values = extract_values_from_condition(&condition);
            Self::look_for_register(&query, &mut values, &rep_nodes, table_type)?;

            if let Ok(Some(frame_)) = Self::execute_update(&query, &rep_nodes, id, &values, 0) {
                frame = frame_
            }
            Self::execute_update(&query, &rep_nodes, id, &values, 1)?; //uno para la tabla de destiny
            Ok(frame)
        } else {
            return Ok(handle_error("Consulta no soportada"));
        }
    }

    fn execute_select(
        query: &str,
        values: &[String],
        replicator_nodes: &Arc<Mutex<HashMap<String, Vec<String>>>>,
        table_type: i32,
    ) -> io::Result<(Frame, String)> {
        let mut register_str = String::new();
        let mut result_body = Vec::new();
        result_body.extend_from_slice(&(2i32).to_be_bytes());
        let mut combined_values = Vec::new();
        for pair in values.chunks(2) {
            if pair.len() == 2 {
                let combined = format!("{}/{}", pair[0], pair[1]);
                combined_values.push(combined);
            }
        }
        let mut processed_ids = HashSet::new(); // HashSet para almacenar los IDs procesados
        for (index, value) in combined_values.into_iter().enumerate() {
            let id_with_data = hashing(value);
            println!("ID QUE DIO EL HASH: {}", id_with_data);

            if !processed_ids.insert(id_with_data) {
                continue; //si no esta id lo inserta en el hash para ver si esta repetido
            }

            let replicators = replicator_nodes
                .lock()
                .map_err(|e| io::Error::new(io::ErrorKind::Other, format!("Lock error: {:?}", e)))?
                .clone();

            let register =
                Self::send_query_to_node(id_with_data, query, &replicators, index, table_type);
            register_str = register_str + &register;
        }
        let frame_response = Self::handle_response(&register_str, &mut result_body);
        Ok((frame_response, register_str))
    }

    fn execute_insert(
        query: &str,
        replicator_nodes: &Arc<Mutex<HashMap<String, Vec<String>>>>,
        id: &String,
        table_type: i32,
    ) -> io::Result<Option<Frame>> {
        let mut result_body = Vec::new();
        let mut frame = Frame::new(OpCode::Error, b"Error executing delete".to_vec());
        match extract_values_insert(query, table_type) {
            Some(value) => {
                let id_with_data = hashing(value);
                let replicators = replicator_nodes
                    .lock()
                    .map_err(|e| {
                        io::Error::new(io::ErrorKind::Other, format!("Lock error: {:?}", e))
                    })?
                    .clone();
                result_body.extend_from_slice(&(5i32).to_be_bytes());
                frame = Self::manage_query_exe(
                    id_with_data,
                    id,
                    query,
                    &mut result_body,
                    table_type,
                    &replicators,
                )?
                .expect("No Valid Frame, return None");
            }
            None => println!("No values found"),
        }
        result_body.extend_from_slice(&(1i32).to_be_bytes()); // kind 1 (void)
        Ok(Some(frame))
    }

    fn execute_create(query: &str, id: &String) -> Frame {
        let mut result_body = Vec::new();
        let mut modified_query = String::new();
        result_body.extend_from_slice(&(6i32).to_be_bytes());
        Self::choose_table_type(query, &mut modified_query, id);
        let mut query_parts = prepare_query_for_parser(&modified_query);

        match parser(&mut query_parts) {
            Ok(parsed_query) => match execute_query(parsed_query) {
                Ok(_) => Frame::new(OpCode::Result, result_body),
                Err(e) => {
                    if e.to_string().contains("Existing Table") {
                        handle_error("Table already exists")
                    } else {
                        handle_error(&format!("Error executing query: {}", e))
                    }
                }
            },
            Err(e) => handle_error(&format!("Error parsing query: {}", e)),
        }
    }

    fn execute_delete(
        query: &str,
        replicator_nodes: &Arc<Mutex<HashMap<String, Vec<String>>>>,
        id: &String,
        values: &[String],
        table_type: i32,
    ) -> io::Result<Option<Frame>> {
        Self::execute_changes(
            query,
            replicator_nodes,
            id,
            values,
            table_type,
            b"Error executing delete",
        )
    }

    fn execute_update(
        query: &str,
        replicator_nodes: &Arc<Mutex<HashMap<String, Vec<String>>>>,
        id: &String,
        values: &[String],
        table_type: i32,
    ) -> io::Result<Option<Frame>> {
        Self::execute_changes(
            query,
            replicator_nodes,
            id,
            values,
            table_type,
            b"Error executing update",
        )
    }

    fn execute_changes(
        query: &str,
        replicator_nodes: &Arc<Mutex<HashMap<String, Vec<String>>>>,
        id: &String,
        values: &[String],
        table_type: i32,
        error_msg: &[u8],
    ) -> io::Result<Option<Frame>> {
        let mut result_body = Vec::new();
        let mut combined_values = Vec::new();
        let mut processed_nodes = HashSet::new();

        for pair in values.chunks(2) {
            if pair.len() == 2 {
                let combined = format!("{}/{}", pair[0], pair[1]);
                combined_values.push(combined);
            }
        }
        let mut frame = Frame::new(OpCode::Error, error_msg.to_vec());
        for value in combined_values {
            let id_with_data = hashing(value);
            if !processed_nodes.insert(id_with_data) {
                continue;
            }
            let replicators = replicator_nodes
                .lock()
                .map_err(|e| io::Error::new(io::ErrorKind::Other, format!("Lock error: {:?}", e)))?
                .clone();
            result_body.extend_from_slice(&(5i32).to_be_bytes());
            frame = Self::manage_query_exe(
                id_with_data,
                id,
                query,
                &mut result_body,
                table_type,
                &replicators,
            )?
            .expect("No Valid Frame, return None");
        }
        Ok(Some(frame))
    }

    fn send_query_to_node(
        id: usize,
        query: &str,
        replicator_nodes: &HashMap<String, Vec<String>>,
        index: usize,
        table_type: i32,
    ) -> String {
        let address = format!("{}:{}", BASE_IP_ADDRESS, BASE_PORT + id);
        let buffer = [0; 1024];
        match TcpStream::connect(address) {
            Ok(mut stream) => {
                let message = format!("{},{},QUERY,{},{}", id, 0, query, table_type);
                if let Err(e) = stream.write_all(message.as_bytes()) {
                    eprintln!("Failed to send query to Node {}: {}", id, e);
                    return format!("{},0,QUERY_ERROR,Failed to send query", id);
                }
                Self::read_response(stream, buffer, id, index)
            }
            Err(e) => Self::manage_node_unavailable(replicator_nodes, id, query, table_type, e),
        }
    }

    fn handle_response(response: &str, result_body: &mut Vec<u8>) -> Frame {
        let parts: Vec<&str> = response.split(',').collect();
        if parts.is_empty() || (parts.len() == 1 && parts[0].is_empty()) {
            return handle_error("Empty or invalid response received");
        }
        if parts.len() < 4 {
            return handle_error(&format!("Invalid response format: {:?}", parts));
        }
        if parts[2] == "QUERY_RESULT" {
            let result = parts[3..].join(",");
            process_query_result(result, result_body)
        } else {
            let error_msg = if parts.len() > 3 {
                parts[3..].join(",")
            } else {
                "Unknown error".to_string()
            };
            handle_error(&error_msg)
        }
    }

    //para cuando toca insertar en el mismo nodo que recibe el insert, no pide el dato a otro nodo ya que es si mismo
    fn handle_query_locally(
        query: &str,
        result_body: &mut Vec<u8>,
        table_type: i32,
        id: &String,
    ) -> Frame {
        let modified_query = add_id_to_table_name(query, id, id, table_type);
        let mut query_parts = prepare_query_for_parser(&modified_query);
        match parser(&mut query_parts) {
            Ok(parsed_query) => match execute_query(parsed_query) {
                Ok(result) => process_query_result(result, result_body),
                Err(e) => handle_error(&format!("Error executing query: {}", e)),
            },
            Err(e) => handle_error(&format!("Error parsing query: {}", e)),
        }
    }

    fn process_node_message(
        stream: &mut TcpStream,
        gossip_digest: &Arc<Mutex<HashMap<String, GossipDigest>>>,
        id: &String,
        _sender: &Sender<(String, String)>,
        message: &str,
    ) -> io::Result<()> {
        let parts: Vec<&str> = message.split(',').collect();
        if parts.len() >= 4 {
            let node_id = parts[0].to_string();
            let message_type = parts[2];
            let mut table_type = 0;
            Self::read_table_type(message_type, &parts, &mut table_type);

            let gossip_digest_guard = gossip_digest.lock().map_err(|e| {
                io::Error::new(io::ErrorKind::Other, format!("Lock error: {:?}", e))
            })?;
            Self::handle_message_type(
                (message_type, parts, message),
                (node_id, id),
                (stream, table_type),
                (gossip_digest_guard, gossip_digest),
            )?;
        }
        Ok(())
    }

    fn execute_query(
        query: &str,
        node_id: &String,
        id: &String,
        stream: &mut TcpStream,
        response_type: &str,
        table_type: i32,
    ) -> io::Result<()> {
        let modified_query = add_id_to_table_name(query, node_id, id, table_type);
        let mut query_parts = prepare_query_for_parser(&modified_query);

        match parser(&mut query_parts) {
            Ok(parsed_query) => match execute_query(parsed_query) {
                Ok(result) => {
                    println!("Executed query from Node {}: {}", node_id, result);
                    let response = format!("{},{},{}_RESULT,{}", id, 0, response_type, result);
                    stream.write_all(response.as_bytes())?;
                }
                Err(e) => {
                    eprintln!("Error executing query from Node {}: {}", node_id, e);
                    let error_response = format!("{},{},{}_ERROR,{}", id, 0, response_type, e);
                    stream.write_all(error_response.as_bytes())?;
                }
            },
            Err(e) => {
                eprintln!("Error parsing query from Node {}: {}", node_id, e);
                let error_response = format!("{},{},{}_ERROR,{}", id, 0, response_type, e);
                stream.write_all(error_response.as_bytes())?;
            }
        }
        Ok(())
    }

    fn handle_replicate(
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
            Self::execute_query(&query, node_id, id, stream, "REPLICATE", table_type)?;
        } else {
            eprintln!("Invalid REPLICATE message format");
        }
        Ok(())
    }

    fn handle_query(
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
            Self::execute_query(&query, node_id, id, stream, "QUERY", table_type)?;
        } else {
            eprintln!("Invalid QUERY message format from Node {}", node_id);
            let error_response = format!("{},{},QUERY_ERROR,Invalid query format", id, 0);
            stream.write_all(error_response.as_bytes())?;
        }
        Ok(())
    }

    fn handle_syn(
        id: &str,
        gossip_digest_guard: &mut HashMap<String, GossipDigest>,
        parts: Vec<&str>,
        stream: &mut TcpStream,
        gossip_digest: &Arc<Mutex<HashMap<String, GossipDigest>>>,
    ) -> io::Result<()> {
        let outdated_nodes = process_gossip(gossip_digest_guard, parts[3], false);

        let ack_gossip = serialize_gossip_digest(gossip_digest_guard);
        let response = format!(
            "{},{},ACK,{}",
            id, gossip_digest_guard[id].heartbeat_state.version, ack_gossip
        );
        stream.write_all(response.as_bytes())?;

        let gossip_digest_clone = Arc::clone(gossip_digest);
        let id_clone = id.to_string();
        let node_id_clone = parts[0].to_string();
        thread::spawn(move || {
            let _ = handle_ack2_message(
                &gossip_digest_clone,
                &id_clone,
                &node_id_clone,
                outdated_nodes,
            );
        });

        Ok(())
    }

    fn discover_nodes(
        neighbors: &Arc<Mutex<Vec<String>>>,
        gossip_digest: &Arc<Mutex<HashMap<String, GossipDigest>>>,
        id: &str,
        node_connections: &Arc<Mutex<HashMap<String, Vec<String>>>>,
    ) -> io::Result<()> {
        let neighbors = neighbors
            .lock()
            .map_err(|e| io::Error::new(io::ErrorKind::Other, format!("Lock error: {:?}", e)))?
            .clone();
        let node_connections = node_connections
            .lock()
            .map_err(|e| io::Error::new(io::ErrorKind::Other, format!("Lock error: {:?}", e)))?;

        println!("Node {} neighbors: {:?}", id, neighbors);
        Self::connect_neighbors(neighbors, id, gossip_digest, node_connections)?;
        Ok(())
    }

    fn attempt_connection(node_id: &str) -> io::Result<()> {
        let address: String = format!(
            "{}:{}",
            BASE_IP_ADDRESS,
            BASE_PORT + node_id.parse::<usize>().unwrap_or(0)
        );
        let stream: TcpStream = TcpStream::connect_timeout(
            &address.parse().map_err(|e| {
                io::Error::new(io::ErrorKind::Other, format!("Error parsing: {:?}", e))
            })?,
            Duration::from_secs(1),
        )?;
        stream.set_read_timeout(Some(Duration::from_millis(100)))?;
        stream.set_write_timeout(Some(Duration::from_millis(100)))?;
        Ok(())
    }

    fn print_state(
        gossip_digest: &Arc<Mutex<HashMap<String, GossipDigest>>>,
        id: &str,
        is_seed_node: bool,
        neighbors: &Arc<Mutex<Vec<String>>>,
    ) -> io::Result<()> {
        println!(
            "Node {} - Seed: {} - Current cluster state:",
            id, is_seed_node
        );
        let gossip_digest_map = gossip_digest
            .lock()
            .map_err(|e| io::Error::new(io::ErrorKind::Other, format!("Lock error: {:?}", e)))?;
        let neighbors = neighbors
            .lock()
            .map_err(|e| io::Error::new(io::ErrorKind::Other, format!("Lock error: {:?}", e)))?;
        let neighbor_set: HashSet<String> = neighbors.iter().cloned().collect();

        Self::actualize_state(gossip_digest_map, neighbor_set, id);
        println!("\n");

        Ok(())
    }
    /// Handle the input exit to cut the execution
    /// This is to stop current run without
    /// closin the terminal.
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
    fn replicate_query(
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
                            let message =
                                format!("{},{},REPLICATE,{},{}", id, 0, query, table_type);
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

    fn send_to_replicators(
        replicator_nodes: &HashMap<String, Vec<String>>,
        id: usize,
        query: &str,
        table_type: i32,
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
                            let message = format!("{},{},QUERY,{},{}", id, 0, query, table_type);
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

    fn manage_node_unavailable(
        replicator_nodes: &HashMap<String, Vec<String>>,
        id: usize,
        query: &str,
        table_type: i32,
        e: Error,
    ) -> String {
        if let Some(replicator_buffer) =
            Self::send_to_replicators(replicator_nodes, id, query, table_type)
        {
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

    // *********************************************************************************************************** //

    fn actualize_state(
        gossip_digest_map: MutexGuard<'_, HashMap<String, GossipDigest>>,
        neighbor_set: HashSet<String>,
        id: &str,
    ) {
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
    }

    fn connect_neighbors(
        neighbors: Vec<String>,
        id: &str,
        gossip_digest: &Arc<Mutex<HashMap<String, GossipDigest>>>,
        mut node_connections: MutexGuard<'_, HashMap<String, Vec<String>>>,
    ) -> Result<(), Error> {
        for node_id in neighbors.iter() {
            if node_id != id && Self::attempt_connection(node_id).is_ok() {
                let mut gossip_digest_guard = gossip_digest.lock().map_err(|e| {
                    io::Error::new(io::ErrorKind::Other, format!("Lock error: {:?}", e))
                })?;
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
                // conexión bidireccional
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
        Ok(())
    }

    fn read_table_type(message_type: &str, parts: &[&str], table_type: &mut i32) {
        if message_type == "REPLICATE" || message_type == "QUERY" {
            match parts.last() {
                Some(last_element) => {
                    *table_type = last_element.parse().expect("Cannot convert to i32")
                }
                None => println!("No hay table_type"),
            }
        }
    }

    fn read_response(
        mut stream: TcpStream,
        mut buffer: [u8; 1024],
        id: usize,
        index: usize,
    ) -> String {
        match stream.read(&mut buffer) {
            Ok(0) => {
                eprintln!("Connection closed by Node {}", id);
                format!("{},0,QUERY_ERROR,Connection closed", id)
            }
            Ok(_) => {
                let result = String::from_utf8_lossy(&buffer).to_string();
                // para un resultado que se arma de a partes en distintos se toma solo el primer header
                if index != 0 {
                    result.lines().skip(1).collect::<Vec<&str>>().join("\n")
                } else {
                    result
                }
            }
            Err(e) => {
                eprintln!("Failed to read response from Node {}: {}", id, e);
                format!("{},0,QUERY_ERROR,Failed to read response", id)
            }
        }
    }

    fn choose_table_type(query: &str, modified_query: &mut String, id: &String) {
        if let Some(pk) = query.find("PRIMARY KEY") {
            if let Some(pk_end) = query[pk..].find(')') {
                let key = &query[pk..pk + pk_end + 1];
                if key.contains("origin") {
                    *modified_query = add_id_to_table_name(query, id, id, 0);
                } else {
                    *modified_query = add_id_to_table_name(query, id, id, 1);
                }
            }
        }
    }

    fn handle_message_type(
        message_info: (&str, Vec<&str>, &str),
        ids: (String, &String),
        shared_resources: (&mut TcpStream, i32),
        gossip_data: (GossipGuard<'_>, &GossipArc),
    ) -> Result<(), Error> {
        let (message_type, parts, message) = message_info;
        let (node_id, id) = ids;
        let (stream, table_type) = shared_resources;
        let (mut gossip_digest_guard, gossip_digest) = gossip_data;

        match message_type {
            "REPLICATE" => {
                Self::handle_replicate(parts, &node_id, id, stream, table_type)?;
            }
            "SYN" => {
                Self::handle_syn(id, &mut gossip_digest_guard, parts, stream, gossip_digest)?;
            }
            "ACK" => {
                let _ = handle_ack_message(gossip_digest, message);
            }
            "ACK2" => {
                process_gossip(&mut gossip_digest_guard, parts[3], true);
            }
            "QUERY" => {
                Self::handle_query(parts, &node_id, id, stream, table_type)?;
            }
            _ => {
                println!(
                    "Tipo de mensaje desconocido del nodo {}: {}",
                    node_id, message_type
                );
            }
        };
        Ok(())
    }

    fn clear_db(
        id: &String,
        query: &str,
        replicator_nodes: &Arc<Mutex<HashMap<String, Vec<String>>>>,
    ) -> io::Result<Frame> {
        let result_body = &mut Vec::new();
        result_body.extend_from_slice(&(5i32).to_be_bytes());
        let frame = Frame::new(OpCode::Result, result_body.to_vec());
        let replicators = replicator_nodes
            .lock()
            .map_err(|e| io::Error::new(io::ErrorKind::Other, format!("Lock error: {:?}", e)))?
            .clone();

        let mut handle_node = |node_id: usize, table_type: i32| -> io::Result<()> {
            Self::manage_query_exe(node_id, id, query, result_body, table_type, &replicators)?
                .expect("No Valid Frame, return None");
            Ok(())
        };
        for node_id in 1..=8 {
            handle_node(node_id, 0)?; // table origin
            handle_node(node_id, 1)?; // table destiny
        }
        Ok(frame)
    }

    fn look_for_register(
        query: &str,
        values: &mut Vec<String>,
        replicator_nodes: &Arc<Mutex<HashMap<String, Vec<String>>>>,
        table_type: i32,
    ) -> Result<(), Error> {
        let query_select = query_to_select(query);

        let select_result_frame =
            Self::execute_select(&query_select, &*values, replicator_nodes, table_type);
        let result_str = clear_data(&select_result_frame?.1);

        let values_hash = if query.contains("origin") {
            extract_unique_column_values(&result_str, "destiny")
        } else {
            extract_unique_column_values(&result_str, "origin")
        };
        for (airport, date) in &values_hash {
            values.push(airport.clone());
            values.push(date.clone());
        }
        Ok(())
    }

    fn manage_query_exe(
        id_with_data: usize,
        id: &String,
        query: &str,
        result_body: &mut Vec<u8>,
        table_type: i32,
        replicators: &HashMap<String, Vec<String>>,
    ) -> io::Result<Option<Frame>> {
        if &id_with_data.to_string() == id {
            let frame = Self::handle_query_locally(query, result_body, table_type, id); // caso de que se debe insertar el nodo en el mismo id que el hash genera

            Self::replicate_query(query, replicators, &id_with_data.to_string(), table_type)?;
            return Ok(Some(frame));
        }
        println!("ID QUE DIO EL HASH: {}", id_with_data);
        let buffer = Self::send_query_to_node(id_with_data, query, replicators, 0, table_type);
        let frame_response = Self::handle_response(&buffer, result_body);
        Self::replicate_query(query, replicators, &id_with_data.to_string(), table_type)?;
        Ok(Some(frame_response))
    }

    //READ REAPAIR
    fn handle_read_repair(
        primary_data: String,
        rep_nodes: &Arc<Mutex<HashMap<String, Vec<String>>>>,
        id: usize,
        query: &str,
        t_type: i32,
    ) -> io::Result<()> {
        let rep_map = {
            let guard = rep_nodes.lock().map_err(|e| {
                io::Error::new(io::ErrorKind::Other, format!("Lock error: {:?}", e))
            })?;
            guard.clone()
        };
        let rep_ids = rep_map
            .get(&id.to_string())
            .ok_or_else(|| io::Error::new(io::ErrorKind::Other, "No replicators found"))?;
        let lines: Vec<&str> = primary_data.lines().collect(); // headers
        if lines.is_empty() {
            return Ok(());
        }

        let header_parts: Vec<&str> = lines[0].split(',').collect(); //  headers, después de QUERY_RESULT
        let headers_start = header_parts
            .iter()
            .position(|&h| h == "QUERY_RESULT")
            .map(|pos| pos + 1)
            .unwrap_or(0);

        let hdrs: Vec<&str> = header_parts[headers_start..].to_vec();
        let p_rec = Self::parse_records(&primary_data)?;
        let mut t_name = String::new();
        match extract_table_name(query) {
            Some(table) => t_name = table,
            None => println!("Error al extraer tabla"),
        }
        let t_data = (t_name.as_str(), t_type);
        Self::process_records(rep_ids, id, query, t_data, p_rec, rep_nodes.clone(), hdrs)?;
        Ok(())
    }

    fn repair_inconsistencies(
        primary_records: &HashMap<String, Record>,
        replicator_records: &HashMap<String, Record>,
        replicator_nodes: &Arc<Mutex<HashMap<String, Vec<String>>>>,
        node_id: usize,
        table_name: &String,
        headers: &[&str],
    ) -> io::Result<()> {
        for (key, primary_record) in primary_records {
            if let Some(replica_record) = replicator_records.get(key) {
                // Comparar cada columna
                for (i, header) in headers.iter().enumerate() {
                    // Comparar valores y timestamps
                    if let (Some(primary_value), Some(replica_value)) =
                        (primary_record.values.get(i), replica_record.values.get(i))
                    {
                        Self::update_record(
                            (primary_value, replica_value),
                            key,
                            (primary_record, replica_record),
                            (table_name, header),
                            replicator_nodes,
                            node_id,
                        )?;
                    }
                }
            }
        }
        Ok(())
    }

    //para parsear los registros y organizarlos por clave
    fn parse_records(data: &str) -> io::Result<HashMap<String, Record>> {
        let mut records = HashMap::new();
        let lines: Vec<&str> = data.lines().collect();
        if lines.is_empty() {
            return Ok(records);
        }
        let header_line = lines[0];
        let header_parts: Vec<&str> = header_line.split(',').collect();

        let headers_start = header_parts // donde empiezan los headers (después de "QUERY_RESULT")
            .iter()
            .position(|&h| h == "QUERY_RESULT")
            .map(|pos| pos + 1)
            .unwrap_or(0);

        let headers: Vec<&str> = header_parts[headers_start..].to_vec();
        let key_indices = Self::get_key_indices(&headers)?;
        let timestamp_idx = headers
            .iter()
            .position(|&h| h == "last_updated")
            .ok_or_else(|| io::Error::new(io::ErrorKind::Other, "No timestamp column found"))?;

        Self::load_rec(lines, headers, key_indices, timestamp_idx, &mut records);
        Ok(records)
    }

    fn get_key_indices(headers: &[&str]) -> io::Result<Vec<usize>> {
        let mut indices = Vec::new();

        for (idx, &header) in headers.iter().enumerate() {
            match header {
                "origin" | "date" | "flight_number" => indices.push(idx),
                _ => continue,
            }
        }
        if indices.len() != 3 {
            return Err(io::Error::new(
                io::ErrorKind::Other,
                format!("Missing required columns. Found indices: {:?}", indices),
            ));
        }

        Ok(indices)
    }

    fn build_key(values: &[&str], key_indices: &[usize]) -> String {
        // construye origin/date/flight_number
        let mut key_parts = Vec::new();
        for &idx in key_indices {
            if let Some(value) = values.get(idx) {
                key_parts.push(*value);
            }
        }
        key_parts.join("/")
    }

    fn process_records(
        rep_ids: &[String],
        node_id: usize,
        query: &str,
        table_data: (&str, i32),
        p_rec: HashMap<String, Record>,
        data: Arc<Mutex<HashMap<String, Vec<String>>>>,
        hdrs: Vec<&str>,
    ) -> Result<(), Error> {
        let (table_name, table_type) = table_data;
        for replicator_id in rep_ids {
            if let Ok(mut stream) = TcpStream::connect(format!(
                "{}:{}",
                BASE_IP_ADDRESS,
                BASE_PORT + replicator_id.parse::<usize>().unwrap_or(0)
            )) {
                let message = format!("{},{},QUERY,{},{}", node_id, 0, query, table_type);
                if stream.write_all(message.as_bytes()).is_ok() {
                    let mut buffer = [0; 1024];
                    if stream.read(&mut buffer).is_ok() {
                        let replicator_data = String::from_utf8_lossy(&buffer).to_string();
                        let replicator_records = Self::parse_records(&replicator_data)?;

                        // Call repair_inconsistencies with less arguments, assuming it can access table_name and real_headers directly.
                        Self::repair_inconsistencies(
                            &p_rec,
                            &replicator_records,
                            &data,
                            node_id,
                            &table_name.to_string(),
                            &hdrs,
                        )?;
                    }
                }
            }
        }
        Ok(())
    }

    fn update_record(
        values: (&String, &String),
        record_key: &str,
        records: (&Record, &Record),
        table_data: (&String, &str),
        replicator_nodes: &Arc<Mutex<HashMap<String, Vec<String>>>>,
        node_id: usize,
    ) -> Result<(), Error> {
        let (primary_value, replica_value) = values;
        let (primary_record, replica_record) = records;
        let (table_name, header) = table_data;

        if primary_value != replica_value {
            let key_parts: Vec<&str> = record_key.split('/').collect();
            if key_parts.len() != 3 {
                return Err(io::Error::new(io::ErrorKind::Other, "Invalid key format"));
            }
            let where_clause = format!(
                "origin = '{}' AND date = '{}'",
                key_parts[1], // origin
                key_parts[2], // date
            );
            let update_query = if primary_record.last_updated > replica_record.last_updated {
                format!(
                    "UPDATE {} SET {} = '{}' WHERE {}",
                    table_name, header, primary_value, where_clause
                )
            } else {
                format!(
                    "UPDATE {} SET {} = '{}' WHERE {}",
                    table_name, header, replica_value, where_clause
                )
            };
            Self::send_repair(update_query, replicator_nodes, node_id)?;
        };
        Ok(())
    }

    fn send_repair(
        update_query: String,
        replicator_nodes: &Arc<Mutex<HashMap<String, Vec<String>>>>,
        node_id: usize,
    ) -> Result<(), Error> {
        let query_bytes = update_query.as_bytes();
        let query_length = (query_bytes.len() as u32).to_be_bytes();
        let mut result_body: Vec<u8> = Vec::new();
        result_body.extend_from_slice(&query_length);
        result_body.extend_from_slice(query_bytes);
        Self::handle_client_query(&result_body, replicator_nodes.clone(), &node_id.to_string())?;
        Ok(())
    }

    fn load_rec(
        lines: Vec<&str>,
        headers: Vec<&str>,
        key_indices: Vec<usize>,
        timestamp_idx: usize,
        records: &mut HashMap<String, Record>,
    ) {
        for line in lines.iter().skip(1) {
            if line.contains('\0') || line.trim().is_empty() {
                continue;
            }
            let values: Vec<&str> = line.split(',').collect();
            if values.len() != headers.len() {
                continue;
            }
            let key = Self::build_key(&values, &key_indices);
            let timestamp = values[timestamp_idx].parse::<u64>().unwrap_or_default();

            records.insert(
                key,
                Record {
                    values: values.iter().map(|&s| s.to_string()).collect(),
                    last_updated: timestamp,
                },
            );
        }
    }
}

#[cfg(test)]
mod tests {
    use crate::node::{Node, BASE_IP_ADDRESS, BASE_PORT};
    use lib::protocols::gossip_digest::GossipDigest;
    use std::{
        collections::HashMap,
        io::{Error, ErrorKind::InvalidData},
        sync::{Arc, Mutex, MutexGuard},
    };

    use lib::cql::parser::parse_data;
    use lib::hash::hashing;

    fn assert_node_is_created_with_valid_id(id: usize) -> Node {
        let node_result: Result<Node, Error> = Node::new(id.to_string());

        assert!(node_result.is_ok());

        node_result.unwrap()
    }

    fn assert_node_has_correct_ip_address(node: &Node, id: usize) {
        let ip_address: String = node.listener.local_addr().unwrap().to_string();

        assert_eq!(
            ip_address,
            format!("{}:{}", BASE_IP_ADDRESS, BASE_PORT + id)
        );
    }

    fn assert_node_has_correct_gossip_digest(node: &Node, id: usize) {
        let gossip_digest: &Arc<Mutex<HashMap<String, GossipDigest>>> = &node.gossip_digest;
        let gossip_digest_guard: MutexGuard<'_, HashMap<String, GossipDigest>> =
            gossip_digest.lock().unwrap();
        let gossip_digest_node: &GossipDigest = gossip_digest_guard.get(&id.to_string()).unwrap();

        assert_eq!(gossip_digest_node.endpoint, format!("127.0.0.{}", id));
        assert_eq!(gossip_digest_node.heartbeat_state.generation, 0);
        assert_eq!(gossip_digest_node.heartbeat_state.version, 0);
        assert_eq!(gossip_digest_node.load_information, "");
    }

    fn assert_non_seed_node_has_correct_neighbors(node: &Node, id: usize) {
        let neighbors: MutexGuard<'_, Vec<String>> = node.neighbors.lock().unwrap();

        assert!(neighbors.contains(&"1".to_string()));
        assert!(neighbors.contains(&id.to_string()));
        assert_eq!(neighbors.len(), 4);
    }

    fn assert_non_seed_node_has_correct_node_connections(node: &Node, id: usize) {
        let node_connections: MutexGuard<'_, HashMap<String, Vec<String>>> =
            node.node_connections.lock().unwrap();

        assert_eq!(node_connections.len(), 8);

        let active_connections_of_node: &Vec<String> =
            node_connections.get(&id.to_string()).unwrap();

        assert_eq!(active_connections_of_node.len(), 2);
        assert!(node_connections
            .get(&active_connections_of_node[0])
            .is_some());
        assert!(node_connections
            .get(&active_connections_of_node[1])
            .is_some());

        let active_connections_of_first_neighbor_node: Vec<String> = node_connections
            .get(&active_connections_of_node[0])
            .unwrap()
            .clone();
        let active_connections_of_second_neighbor_node: Vec<String> = node_connections
            .get(&active_connections_of_node[1])
            .unwrap()
            .clone();

        assert_eq!(active_connections_of_first_neighbor_node[0], id.to_string());
        assert_eq!(
            active_connections_of_second_neighbor_node[0],
            id.to_string()
        );
    }

    fn assert_node_has_correct_replicators(node: Node) {
        let replicator_nodes: MutexGuard<'_, HashMap<String, Vec<String>>> =
            node.replicator_nodes.lock().unwrap();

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
        let node: Result<Node, Error> = Node::new("7".to_string());

        let duplicated_node: Result<Node, Error> = Node::new("7".to_string());

        assert!(node.is_ok());
        assert!(duplicated_node.is_err());
    }

    #[test]
    fn test_hashing() {
        let value = "test_key".to_string();
        let result = hashing(value);
        assert!(result >= 1 && result <= 8);
    }

    #[test]
    fn test_parse_data() {
        let data = "id,destination,origin\n1,New York,London\n2,Paris,Berlin\n";
        let (cols, rows) = parse_data(data);
        assert_eq!(cols, vec!["id", "destination", "origin"]);
        assert_eq!(
            rows,
            vec![
                vec!["1", "New York", "London"],
                vec!["2", "Paris", "Berlin"]
            ]
        );
    }
}
