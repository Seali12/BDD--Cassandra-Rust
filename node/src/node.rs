/*
Correr el programa: cargo run --bin nodo-id
*/

const BASE_PORT: usize = 8000;
static BASE_IP_ADDRESS: &str = "127.0.0.1";
const VERSION: u8 = 0x03;
const HEADER_SIZE: usize = 9;

use std::{
    borrow::Cow, collections::{HashMap, HashSet}, io::{self, Error, ErrorKind::InvalidData, Read, Write}, net::{SocketAddr, TcpListener, TcpStream}, sync::{
        mpsc::{channel, Sender},
        Arc, Mutex, MutexGuard,
    }, thread, time::{Duration, Instant}
};

use crate::{gossip_digest::GossipDigest, heartbeat_state::HeartBeatState};
use rand::{seq::SliceRandom, Rng};
use crate::cql::parser::parser;
use crate::cql::execute::execute_query;


#[derive(Debug, Clone, Copy)]
pub enum OpCode {
    Error = 0x00,
    Startup = 0x01,
    Ready = 0x02,
    Authenticate = 0x03,
    Options = 0x05,
    Supported = 0x06,
    Query = 0x07,
    Result = 0x08,
    Prepare = 0x09,
    Execute = 0x0A,
}

impl TryFrom<u8> for OpCode {
    type Error = io::Error;

    fn try_from(value: u8) -> Result<Self, <Self as TryFrom<u8>>::Error> {
        match value {
            0x00 => Ok(OpCode::Error),
            0x01 => Ok(OpCode::Startup),
            0x02 => Ok(OpCode::Ready),
            0x03 => Ok(OpCode::Authenticate),
            0x05 => Ok(OpCode::Options),
            0x06 => Ok(OpCode::Supported),
            0x07 => Ok(OpCode::Query),
            0x08 => Ok(OpCode::Result),
            0x09 => Ok(OpCode::Prepare),
            0x0A => Ok(OpCode::Execute),
            _ => Err(io::Error::new(io::ErrorKind::InvalidData, "Invalid OpCode")),
        }
    }
}

#[derive(Debug)]
pub struct Frame {
    version: u8,
    flags: u8,
    stream: i16,
    pub opcode: OpCode,
    length: i32,
    pub body: Vec<u8>,
}

impl Frame {
    pub fn new(opcode: OpCode, body: Vec<u8>) -> Self {
        Frame {
            version: VERSION,
            flags: 0,
            stream: 0,
            opcode,
            length: body.len() as i32,
            body,
        }
    }

    pub fn to_bytes(&self) -> Vec<u8> {
        let mut bytes = Vec::with_capacity(HEADER_SIZE + self.body.len());
        bytes.push(self.version);
        bytes.push(self.flags);
        bytes.extend_from_slice(&self.stream.to_be_bytes());
        bytes.push(self.opcode as u8);
        bytes.extend_from_slice(&self.length.to_be_bytes());
        bytes.extend_from_slice(&self.body);
        bytes
    }

    pub fn from_reader<R: Read>(reader: &mut R) -> io::Result<Self> {
        let mut header = [0u8; HEADER_SIZE];
        reader.read_exact(&mut header)?;

        let version = header[0];
        let flags = header[1];
        let stream = i16::from_be_bytes([header[2], header[3]]);
        let opcode = OpCode::try_from(header[4])?;
        let length = i32::from_be_bytes([header[5], header[6], header[7], header[8]]);

        let mut body = vec![0u8; length as usize];
        reader.read_exact(&mut body)?;

        Ok(Frame {
            version,
            flags,
            stream,
            opcode,
            length,
            body,
        })
    }
}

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

        let (message_sender, receiver) = channel();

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

        let replicators;
        if Self::is_keyspace_1(&id){
            replicators = vec![
                "1".to_string(),
                "2".to_string(),
                "3".to_string(),
                "4".to_string(),
            ];
        } else {
            replicators = vec![
                "5".to_string(),
                "6".to_string(),
                "7".to_string(),
                "8".to_string(),
            ];
        }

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
        self.start_listener()?;
        self.start_heartbeat_increment();
        self.start_gossip();
        self.start_discovery();
        self.start_periodic_print();
        self.start_sampling();
        self.start_client_handler()?;  
        Ok(())
    }

    
    fn start_client_handler(&self) -> io::Result<()>  {
        let listener = Arc::clone(&self.listener);
        let id = Arc::clone(&self.id);
        
        thread::spawn(move || {
            for stream in listener.incoming() {
                let id: Arc<String> = Arc::clone(&id);
                match stream {
                    Ok(stream) => {
                        thread::spawn(move || {
                            Self::handle_client(stream, &id);
                        });
                    }
                    Err(_) => println!("error")
                }
                  
            }
        });

        Ok(())
    }
    

    // fn start_listener(&self) -> io::Result<()> {
    //     let id: Arc<String> = Arc::clone(&self.id);
    //     let listener: Arc<TcpListener> = Arc::clone(&self.listener);
    //     let sender: Sender<(String, String)> = self.message_sender.clone();
    //     let gossip_digest: Arc<Mutex<HashMap<String, GossipDigest>>> =
    //         Arc::clone(&self.gossip_digest);

    //     thread::spawn(move || {
    //         for stream in listener.incoming() {
    //             let gossip_digest: Arc<Mutex<HashMap<String, GossipDigest>>> =
    //                 Arc::clone(&gossip_digest);
    //             let id: Arc<String> = Arc::clone(&id);
    //             let sender: Sender<(String, String)> = sender.clone();

    //             thread::spawn(move || {
    //                 if let Ok(mut stream) = stream   {
    //                     Self::handle_connection(&mut stream, &gossip_digest, &id, &sender);
    //                     Self::handle_client(stream, &id);
    //                 } 
                    
    //             });
    //         }
    //     });

    //     Ok(())
    // }

    fn start_listener(&self) -> io::Result<()> {
        let id: Arc<String> = Arc::clone(&self.id);
        let listener: Arc<TcpListener> = Arc::clone(&self.listener);
        let sender: Sender<(String, String)> = self.message_sender.clone();
        let gossip_digest: Arc<Mutex<HashMap<String, GossipDigest>>> =
            Arc::clone(&self.gossip_digest);

        thread::spawn(move || {
            for stream in listener.incoming() {
                let gossip_digest: Arc<Mutex<HashMap<String, GossipDigest>>> =
                    Arc::clone(&gossip_digest);
                let id: Arc<String> = Arc::clone(&id);
                let sender: Sender<(String, String)> = sender.clone();

                thread::spawn(move || {
                    if let Ok(mut stream) = stream {
                        Self::handle_connection(
                            &mut stream,
                            &gossip_digest,
                            &id,
                            &sender,
                        )
                    }
                });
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
            Self::send_syn_to_random_node(&gossip_digest, &id, &neighbors);
        });
    }

    fn start_discovery(&self) {
        let gossip_digest: Arc<Mutex<HashMap<String, GossipDigest>>> =
            Arc::clone(&self.gossip_digest);
        let id: Arc<String> = Arc::clone(&self.id);
        let is_seed_node = self.is_seed_node;
        let neighbors = Arc::clone(&self.neighbors);
        let node_connections = Arc::clone(&self.node_connections);

        thread::spawn(move || loop {
            thread::sleep(Duration::from_secs(1));
            Self::discover_nodes(
                &neighbors,
                &gossip_digest,
                &id,
                &node_connections,
            );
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
                        neighbors_guard[index] = new.clone();
                    }

                    // Update node_connections
                    if let Some(connections) = node_connections_guard.get_mut(&*id) {
                        if let Some(pos) = connections.iter().position(|x| x == old) {
                            connections[pos] = new.clone();
                        }
                    }
                    if let Some(old_connections) = node_connections_guard.get_mut(old) {
                        old_connections.retain(|x| x != &*id);
                    }
                    node_connections_guard
                        .entry(new.clone())
                        .or_insert_with(Vec::new)
                        .push(id.to_string());
                }

                println!("Node {} updated neighbors: {:?}", *id, *neighbors_guard);
            }
        });
    }

    fn handle_client(
        mut stream: TcpStream,
        id: &String,
    ) {
        let mut buffer = [0u8; 1024];
        
        loop {
            let size = stream.read(&mut buffer).unwrap();
            if size == 0 { break; }  // Client disconnected
    
            if let Ok(frame) = Frame::from_reader(&mut &buffer[..size]) {
                println!("Received client frame: {:?}", frame);
                let response = match frame.opcode {
                    OpCode::Startup => Self::handle_startup(),
                    OpCode::Query => Self::handle_client_query(&frame.body, &id),
                    _ => {
                        println!("Unexpected OpCode from client: {:?}", frame.opcode);
                        Self::handle_error("Unexpected OpCode")
                    }
                };
                
                stream.write_all(&response.to_bytes()).unwrap();
            } else {
                eprintln!("Error parsing client frame");
                stream.write_all(&Self::handle_error("Invalid frame").to_bytes()).unwrap();
            }
        }
        
    }
    
    fn handle_client_query(body: &[u8], id: &String) -> Frame {
        let query_length = i32::from_be_bytes([body[0], body[1], body[2], body[3]]) as usize;
        if body.len() < 4 + query_length {
            return Frame::new(OpCode::Error, b"Query incomplete".to_vec());
        }
        let query = String::from_utf8_lossy(&body[4..4+query_length]).to_string();
        
        if query.contains("SELECT") {
            let mut result_body = Vec::new();
            result_body.extend_from_slice(&(2i32).to_be_bytes()); // kind = 2 (Rows)
            println!("Query received: {}", query);

            let modified_query = Self::add_id_to_table_name(&query, &id);
            // Preparar y ejecutar la consulta
            let mut query_parts = Self::prepare_query_for_parser(&modified_query);
            let query = parser(&mut query_parts);
            let mut output_buffer = std::io::stdout();
            
            match query {
                Ok(query) => {
                    match execute_query(query, &mut output_buffer) {
                        Ok(result) => {
                            let (cols, rows) = Self::parse_data(&result);
                            let flags: i32 = 0;
                            
                            result_body.extend_from_slice(&flags.to_be_bytes());
                            result_body.extend_from_slice(&cols.len().to_be_bytes());
                            
                            
                            for col in cols {
                                result_body.extend_from_slice(&(col.len() as u16).to_be_bytes());
                                result_body.extend_from_slice(col.as_bytes());
                            
                                let type_str = "text";
                                result_body.extend_from_slice(&(type_str.len() as u16).to_be_bytes());
                                result_body.extend_from_slice(type_str.as_bytes());
                            }
                            result_body.extend_from_slice(&rows.len().to_be_bytes());
                            for row in rows {
                                for value in row {
                                    result_body.extend_from_slice(&(value.len() as i32).to_be_bytes());
                                    result_body.extend_from_slice(value.as_bytes());
                                }
                            }
                            println!("{:?}", result_body);
                            return Frame::new(OpCode::Result, result_body);
                        }
                        Err(e) => {
                            eprintln!("Error ejecutando la consulta: {}", e);
                        }
                    }
                }
                Err(e) => {
                    eprintln!("Error parseando la consulta: {}", e);
                }
            }
            return Frame::new(OpCode::Result, result_body);
        } else if query.starts_with("insert ") || query.starts_with("update ") || query.starts_with("delete ") {
            let mut result_body: Vec<u8> = Vec::new();
            result_body.extend_from_slice(&(1i32).to_be_bytes()); // kind = 1 (Void)
            return Frame::new(OpCode::Result, result_body);
        } else if query.starts_with("create ") || query.starts_with("alter ") || query.starts_with("drop ") {
            let mut result_body = Vec::new();
            result_body.extend_from_slice(&(5i32).to_be_bytes()); // kind = 5 
            result_body.extend_from_slice(b"SCHEMA_CHANGE");
            return Frame::new(OpCode::Result, result_body);
        } else {
            return Self::handle_error("Consulta no soportada");
        }
    }

    fn parse_data(data: &str) -> (Vec<&str>, Vec<Vec<&str>>) {
        // Dividir los datos en líneas
        let lines: Vec<&str> = data.split('\n').collect();
    
        // La primera línea contiene los headers (nombres de las columnas)
        let headers: Vec<&str> = lines[0].split(',').collect();
    
        // Las líneas restantes son las filas con los datos
        let mut rows: Vec<Vec<&str>> = lines[1..]
            .iter()
            .map(|line| line.split(',').collect())
            .collect();
        
        rows.pop();
        (headers, rows)
    }



    fn handle_error(message: &str) -> Frame {
        let mut body = Vec::new();
        body.extend_from_slice(&(0x0000i16).to_be_bytes()); // error code
        body.extend_from_slice(&(message.len() as i16).to_be_bytes());
        body.extend_from_slice(message.as_bytes());
        Frame::new(OpCode::Error, body)
    }

    fn handle_startup() -> Frame {
        println!("A client has connected!");
        Frame::new(OpCode::Ready, Vec::new())
    }


    fn handle_connection(
        stream: &mut TcpStream,
        gossip_digest: &Arc<Mutex<HashMap<String, GossipDigest>>>,
        id: &str,
        sender: &Sender<(String, String)>,
    ) {
        let mut buffer: [u8; 1024] = [0; 1024];

        if let Ok(size) = stream.read(&mut buffer) {
            if size > 0 {
                let message: Cow<'_, str> = String::from_utf8_lossy(&buffer[..size]);
                let parts: Vec<&str> = message.split(',').collect();
                if parts.len() >= 4 {
                    let node_id: String = parts[0].to_string();
                    let message_type: &str = parts[2];

                    let mut gossip_digest_guard: MutexGuard<'_, HashMap<String, GossipDigest>> =
                        gossip_digest.lock().unwrap();

                    match message_type {
                        "SAMPLING_REQUEST" => {
                            if let Ok(response) =
                                Self::handle_sampling_request(id, gossip_digest_guard, &node_id)
                            {
                                stream.write_all(response.as_bytes()).unwrap();
                            }
                        }
                        "SYN" => {
                            //println!("Recibi SYN del nodo {}, mensaje: {}", node_id, message);
                            let outdated_nodes: Vec<String> =
                                Self::process_gossip(&mut gossip_digest_guard, parts[3], false);

                            // ACK
                            let ack_gossip: String =
                                Self::serialize_gossip_digest(&gossip_digest_guard);
                            //println!("{:?}", gossip_digest_guard);
                            let response: String = format!(
                                "{},{},ACK,{}",
                                id, gossip_digest_guard[id].heartbeat_state.version, ack_gossip
                            );
                            stream.write_all(response.as_bytes()).unwrap();
                            //println!("Envie ACK al nodo {}, mensaje: {}", node_id, response);

                            // ACK2
                            let gossip_digest_clone: Arc<Mutex<HashMap<String, GossipDigest>>> =
                                Arc::clone(gossip_digest);
                            let id_clone: String = id.to_string();
                            let node_id_clone: String = node_id.clone();
                            thread::spawn(move || {
                                Self::send_ack2(
                                    &gossip_digest_clone,
                                    &id_clone,
                                    &node_id_clone,
                                    outdated_nodes,
                                );
                            });
                        }
                        "ACK2" => {
                            //println!("Recibi ACK2 del nodo {}, mensaje: {}", node_id, message);
                            Self::process_gossip(&mut gossip_digest_guard, parts[3], true);
                        }
                        "CUSTOM" => {
                            if parts.len() >= 5 {
                                let custom_message: String = parts[4..].join(",");
                                sender.send((node_id.clone(), custom_message)).unwrap();
                            }
                            let response = format!(
                                "{},{},ACK",
                                id, gossip_digest_guard[id].heartbeat_state.version
                            );
                            stream.write_all(response.as_bytes()).unwrap();
                            println!("Recibi CUSTOM del nodo {}, mensaje: {}", node_id, message);
                        }
                        _ => {
                            println!(
                                "Tipo de mensaje desconocido del nodo {}: {}",
                                node_id, message_type
                            );
                        }
                    }
                }
            }
        }
    }

    fn serialize_gossip_digest(gossip_digest: &HashMap<String, GossipDigest>) -> String {
        gossip_digest
            .iter()
            .map(|(id, digest)| {
                format!(
                    "{}:{}:{}:{}:{}:{}",
                    id,
                    digest.endpoint,
                    digest.load_information,
                    digest.heartbeat_state.generation,
                    digest.heartbeat_state.version,
                    digest.last_updated.elapsed().as_secs()
                )
            })
            .collect::<Vec<String>>()
            .join("|")
    }

    fn process_gossip(
        gossip_digest: &mut HashMap<String, GossipDigest>,
        serialized_gossip: &str,
        to_modify: bool,
    ) -> Vec<String> {
        let mut outdated_nodes: Vec<String> = Vec::new();

        for node_info in serialized_gossip.split('|') {
            let info_parts: Vec<&str> = node_info.split(':').collect();

            if info_parts.len() == 6 {
                let remote_id = info_parts[0].to_string();
                let remote_endpoint = info_parts[1].to_string();
                let remote_information = info_parts[2].to_string();
                let remote_generation = info_parts[3].parse::<usize>().unwrap_or(0);
                let remote_version = info_parts[4].parse::<usize>().unwrap_or(0);
                let remote_last_updated =
                    Instant::now() - Duration::from_secs(info_parts[5].parse::<u64>().unwrap_or(0));

                let should_update = if let Some(existing_digest) = gossip_digest.get(&remote_id) {
                    remote_generation > existing_digest.heartbeat_state.generation
                        || (remote_generation == existing_digest.heartbeat_state.generation
                            && remote_version > existing_digest.heartbeat_state.version)
                } else {
                    true
                };

                if should_update {
                    if to_modify {
                        gossip_digest
                            .entry(remote_id.clone())
                            .and_modify(|e| {
                                e.endpoint.clone_from(&remote_endpoint);
                                e.heartbeat_state.generation = remote_generation;
                                e.heartbeat_state.version = remote_version;
                                e.last_updated = remote_last_updated;
                                e.load_information.clone_from(&remote_information);
                            })
                            .or_insert(GossipDigest {
                                endpoint: remote_endpoint,
                                heartbeat_state: HeartBeatState {
                                    generation: remote_generation,
                                    version: remote_version,
                                },
                                last_updated: remote_last_updated,
                                load_information: remote_information,
                            });

                        //println!("Updated information for Node {}", remote_id);
                    }
                } else {
                    outdated_nodes.push(remote_id.clone());
                }
            }
        }

        outdated_nodes
    }

    fn send_ack2(
        gossip_digest: &Arc<Mutex<HashMap<String, GossipDigest>>>,
        id: &str,
        node_id: &str,
        outdated_nodes: Vec<String>,
    ) {
        if outdated_nodes.is_empty() {
            return;
        }

        let gossip_digest_guard = gossip_digest.lock().unwrap();
        let mut ack2_gossip = String::new();

        for node in outdated_nodes {
            if let Some(digest) = gossip_digest_guard.get(&node) {
                ack2_gossip.push_str(&format!(
                    "{}:{}:{}:{}:{}|",
                    node,
                    digest.endpoint,
                    digest.heartbeat_state.generation,
                    digest.heartbeat_state.version,
                    digest.last_updated.elapsed().as_secs()
                ));
            }
        }

        if !ack2_gossip.is_empty() {
            ack2_gossip.pop(); // elimino '|'
            let message = format!(
                "{},{},ACK2,{}",
                id, gossip_digest_guard[id].heartbeat_state.version, ack2_gossip
            );

            if let Ok(mut stream) = TcpStream::connect(format!(
                "{}:{}",
                BASE_IP_ADDRESS,
                BASE_PORT + node_id.parse::<usize>().unwrap_or(0)
            )) {
                if stream.write_all(message.as_bytes()).is_ok() {
                    //println!("Envie ACK2 al nodo {}, mensaje: {}", node_id, message);
                } else {
                    //println!("Fallo al enviar ACK2 al nodo {}", node_id);
                }
            } else {
                println!("Fallo al conectar con el nodo {} para ACK2", node_id);
            }
        }
    }

    fn send_syn_to_random_node(
        gossip_digest: &Arc<Mutex<HashMap<String, GossipDigest>>>,
        id: &str,
        neighbors: &Arc<Mutex<Vec<String>>>,
    ) {
        let gossip_digest_guard = gossip_digest.lock().unwrap();
        let serialized_gossip = Self::serialize_gossip_digest(&gossip_digest_guard);
        let neighbors = neighbors.lock().unwrap().clone();
        drop(gossip_digest_guard);

        let available_neighbors: Vec<String> = neighbors
            .into_iter()
            .filter(|node_id| node_id != id)
            .collect();

        if let Some(random_node) = available_neighbors.choose(&mut rand::thread_rng()) {
            if let Err(e) =
                Self::send_syn_to_node(gossip_digest, id, random_node, &serialized_gossip)
            {
                println!("Error al enviar SYN al nodo {}: {}", random_node, e);
            }
        }
    }

    fn send_syn_to_node(
        gossip_digest: &Arc<Mutex<HashMap<String, GossipDigest>>>,
        id: &str,
        node_id: &str,
        serialized_gossip: &str,
    ) -> io::Result<()> {
        let mut stream = TcpStream::connect_timeout(
            &format!(
                "{}:{}",
                BASE_IP_ADDRESS,
                BASE_PORT + node_id.parse::<usize>().unwrap_or(0)
            )
            .parse()
            .unwrap(),
            Duration::from_secs(5),
        )?;

        let gossip_digest_guard: MutexGuard<'_, HashMap<String, GossipDigest>> =
            gossip_digest.lock().unwrap();
        let message: String = format!(
            "{},{},SYN,{}",
            id, gossip_digest_guard[id].heartbeat_state.version, serialized_gossip
        );
        drop(gossip_digest_guard);

        stream.write_all(message.as_bytes())?;
        println!("Envié SYN al nodo {}", node_id);

        stream.set_read_timeout(Some(Duration::from_secs(5)))?;

        let mut response = [0; 1024];
        match stream.read(&mut response) {
            Ok(size) => {
                let response_str = String::from_utf8_lossy(&response[..size]);

                let gossip_digest_clone = Arc::clone(gossip_digest);
                let response_str_clone = response_str.to_string();

                thread::spawn(move || {
                    Self::handle_ack_message(&gossip_digest_clone, &response_str_clone);
                });
            }
            Err(e) => println!("No se recibió respuesta del nodo {}: {}", node_id, e),
        }

        Ok(())
    }

    fn handle_ack_message(
        gossip_digest: &Arc<Mutex<HashMap<String, GossipDigest>>>,
        message: &str,
    ) {
        let parts: Vec<&str> = message.split(',').collect();
        if parts.len() >= 4 && parts[2] == "ACK" {
            let mut gossip_digest_guard = gossip_digest.lock().unwrap();

            Self::process_gossip(&mut gossip_digest_guard, parts[3], true);
        }
    }

    fn handle_sampling_request(
        id: &str,
        gossip_digest_guard: MutexGuard<'_, HashMap<String, GossipDigest>>,
        requester_id: &str,
    ) -> io::Result<String> {
        let mut available_nodes: Vec<String> = gossip_digest_guard
            .keys()
            .filter(|&node_id| node_id != requester_id && node_id != id)
            .cloned()
            .collect();

        available_nodes.shuffle(&mut rand::thread_rng());
        let response = available_nodes
            .iter()
            .take(2)
            .cloned()
            .collect::<Vec<String>>()
            .join(",");

        Ok(response)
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
            if node_id != id {
                if Self::attempt_connection(node_id).is_ok() {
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
                        .push(id.to_string());
                }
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

    fn add_id_to_table_name(query: &str, id: &String) -> String {
    if let Some(from_pos) = query.to_lowercase().find("from") {
        let before_from = &query[..from_pos + 4]; 
        let after_from = &query[from_pos + 4..].trim(); 

        if let Some(space_pos) = after_from.find(' ') {
            let table_name = &after_from[..space_pos]; 
            let rest_of_query = &after_from[space_pos..]; 

            let modified_table_name = format!("{}{}", table_name, id);

            return format!("{} {}{}", before_from, modified_table_name, rest_of_query);
        } else {
            let table_name = after_from;
            let modified_table_name = format!("{}{}", table_name, id);
            return format!("{} {}", before_from, modified_table_name);
        }
    }

    query.to_string()
}

    fn prepare_query_for_parser(input: &str) -> Vec<String> {
        vec![
            "cargo run".to_string(),
            "tablas".to_string(),
            input.to_string(),
        ]
    }

    pub fn send_custom_message(message: String, id_sender_node: &str, id_receiver_node: &str) {
        if let Ok(mut stream) = TcpStream::connect(format!(
            "{}:{}",
            BASE_IP_ADDRESS,
            BASE_PORT + id_receiver_node.parse::<usize>().unwrap_or(0)
        )) {
            let message = format!("{},{},CUSTOM,{}", id_sender_node, message, message);

            if stream.write_all(message.as_bytes()).is_ok() {
                let mut response: [u8; 1024] = [0; 1024];
                if stream.read(&mut response).is_ok() {
                    println!("Mensaje enviado correctamente a Node {}", id_receiver_node);
                }
            }
        } else {
            println!("No se pudo conectar con Node {}", id_receiver_node);
        }
    }

    // *** FUNCIONES READ REPAIR Y PASAJE DE DATOS ***

    fn is_keyspace_1(id:&String) -> bool{
        return id == "1" || id == "2" || id == "3" || id == "4";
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
