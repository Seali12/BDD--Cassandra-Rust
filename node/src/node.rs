//!This modulo Creates the node, initialize the neighbors , replicators,
//! and data from the csv
//! also start the 8 threads like start_heartbear_increment, start_gossip
//! discover_node, etc
use lib::account::Account;
use lib::configuration::Configuration;
use lib::consistency::{get_consistency_level, ConsistencyLevel};
use lib::hash::hashing;
use lib::permissions::Permissions;
use lib::protocols::native_protocol::{handle_authentication, verify_autentication};
use lib::protocols::{
    gossip_digest::GossipDigest,
    gossip_protocol::{handle_ack_message, handle_syn, process_gossip, send_syn_to_random_nodes},
    native_protocol::{handle_error, process_query_result, Frame, OpCode},
};
use lib::record::{parse_records, Record};
use lib::{
    cql::errors::ErrorCql,
    cql::execute::execute_query,
    cql::file_handler::create_or_load_file,
    cql::parser::{
        clear_data, extract_table_name, extract_unique_column_values,
        extract_values_from_condition, extract_values_insert, extract_where_clause,
        parse_header_and_data, parse_values_from_insert, parser, prepare_query_for_parser,
        query_to_select, read_table_type,
    },
};
use lib::{
    crypto::{decrypt_message, encrypt_message, send_encrypted_data, string_to_frame},
    replicate_tools::{handle_replicate, log_query, manage_node_unavailable, replicate_query},
    utils_node::{
        check_if_flight_exist, check_value_to_hash, choose_table_type, clear_files,
        create_node_csv_files, create_node_directories, execute_pk_query, extract_value_from_query,
        find_latest_records_by_flight, generate_rand_neighbors, get_replicator_ids,
        group_records_by_hash, handle_query, initialize_replicators, initilize_node_information,
        is_pk_destiny_or_origin, parse_client_query, query_locally, replace_neighbors,
        values_to_hash, write_files_for_insert,
    },
};
use rand::Rng;

use std::fs::OpenOptions;
use std::path::PathBuf;
use std::time::{SystemTime, UNIX_EPOCH};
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
pub type NodeInfo<'a> = (&'a Arc<Mutex<usize>>, &'a Arc<Mutex<Vec<String>>>);
type GossipMap = HashMap<String, GossipDigest>;
type GossipGuard<'a> = MutexGuard<'a, GossipMap>;
type GossipArc = Arc<Mutex<GossipMap>>;

const BASE_PORT: usize = 8000;
static BASE_IP_ADDRESS: &str = "node";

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
    pub configuration: Configuration,
    pub accounts: Option<Arc<Vec<Account>>>,
    nodes: Arc<Mutex<usize>>,
    inactive_nodes: Arc<Mutex<Vec<String>>>,
}

impl Node {
    /// Creates a new `Node` instance, attempting to connect to the specified port.
    ///
    /// # Arguments
    /// * `id` - The id to generate the port number according to 8000 + id
    ///
    /// # Returns
    /// Returns a Node initialize and functional with its neighbors and replicators
    pub fn new(id: String, configuration: Configuration) -> Result<Self, Error> {
        if id.parse::<usize>().is_err() {
            return Err(Error::new(InvalidData, "Node id is not valid"));
        }
        let (listener, node_information_for_gossip) = initilize_node_information(&id)?;
        let (message_sender, _) = channel();
        let mut init_neighs = Vec::new();
        let seed: usize = configuration.get::<usize>("id_seed_node").unwrap_or(1);
        let is_seed: bool = id == seed.to_string();
        let mut node_conex = HashMap::new();
        let nodes: usize = configuration.get::<usize>("nodes").unwrap_or(8);

        for i in 1..=nodes {
            node_conex.insert(i.to_string(), Vec::new());
        }
        let neigh: usize = configuration.get::<usize>("neighbors").unwrap_or(4);
        let init_n = &mut init_neighs;

        Self::initialize_neighbors(is_seed, init_n, &id, &mut node_conex, nodes, neigh, seed)?;
        let replicators = initialize_replicators(
            &Arc::new(Mutex::new(nodes)),
            &Arc::new(Mutex::new(Vec::new())),
        );
        let init_file = match Self::prepare_directory(is_seed, nodes, &replicators, &configuration)
        {
            Ok(value) => value,
            Err(value) => return *value,
        };

        let node = Node {
            id: Arc::new(id.clone()),
            listener: Arc::new(listener),
            message_sender,
            gossip_digest: Arc::new(Mutex::new(node_information_for_gossip)),
            is_seed_node: is_seed,
            neighbors: Arc::new(Mutex::new(init_neighs)),
            node_connections: Arc::new(Mutex::new(node_conex)),
            replicator_nodes: Arc::new(Mutex::new(replicators)),
            configuration: configuration.clone(),
            accounts: None,
            nodes: Arc::new(Mutex::new(nodes)),
            inactive_nodes: Arc::new(Mutex::new(Vec::new())),
        };
        let nodes_i = &Arc::new(Mutex::new(Vec::new()));
        if is_seed {
            node.init_data(&id, init_file, &Arc::new(Mutex::new(nodes)), nodes_i)?;
        }

        if let Some(value) = Self::notify_new_node(nodes, id) {
            return value;
        }
        Ok(node)
    }

    fn notify_new_node(nodes: usize, id: String) -> Option<Result<Node, Error>> {
        if nodes < id.parse::<usize>().unwrap_or(8) {
            if let Err(e) = Self::notify_seed_node(&id) {
                return Some(Err(Error::new(
                    InvalidData,
                    format!("Failed to notify seed node: {}", e),
                )));
            }
        }
        None
    }

    fn prepare_directory(
        is_seed_node: bool,
        nodes: usize,
        replicators: &HashMap<String, Vec<String>>,
        configuration: &Configuration,
    ) -> Result<String, Box<Result<Node, Error>>> {
        let mut initialization_file = String::new();
        if is_seed_node {
            if let Err(e) = create_node_directories(nodes) {
                return Err(Box::new(Err(Error::new(
                    InvalidData,
                    format!("Failed to create node directories: {}", e),
                ))));
            }
            if let Err(e) = create_node_csv_files(nodes, replicators) {
                return Err(Box::new(Err(Error::new(
                    InvalidData,
                    format!("Failed to create CSV files: {}", e),
                ))));
            }
            initialization_file = configuration
                .get::<String>("initialization_file")
                .unwrap_or("initial_data.txt".to_string());
        }
        Ok(initialization_file)
    }

    fn notify_seed_node(new_node_id: &str) -> io::Result<()> {
        let direction_node = BASE_IP_ADDRESS.to_owned() + "1";
        let address = format!("{}:{}", direction_node, BASE_PORT);
        let stream = TcpStream::connect(address.clone());
        match stream {
            Ok(mut stream) => {
                let message = format!("{}/0/NEW_NODE/0", new_node_id);
                let encrypted_data = encrypt_message(&message);
                stream.write_all(&encrypted_data)?;
                Ok(())
            }
            Err(e) => Err(io::Error::new(
                io::ErrorKind::Other,
                format!("Failed to connect to seed node: {}", e),
            )),
        }
    }

    fn execute_queries_from_file(
        replicator_nodes: &Arc<Mutex<HashMap<String, Vec<String>>>>,
        id: &String,
        accounts: &Option<Arc<Vec<Account>>>,
        nodes: &Arc<Mutex<usize>>,
        node_i: &Arc<Mutex<Vec<String>>>,
    ) -> io::Result<()> {
        let file = File::open("queries.txt")?;
        let reader = BufReader::new(file);

        Self::clear_file_content("estadoVuelos.txt")?;
        Self::clear_file_content("seguimientoVuelos.txt")?;
        for (index, line) in reader.lines().enumerate() {
            match line {
                Ok(query) => {
                    let query_bytes = query.into_bytes();
                    let query_length = query_bytes.len() as i32;
                    let mut body = query_length.to_be_bytes().to_vec();
                    body.extend_from_slice(&query_bytes);

                    match Self::handle_client_query(
                        &body,
                        Arc::clone(replicator_nodes),
                        id,
                        accounts,
                        nodes,
                        node_i,
                        &true,
                    ) {
                        Ok(Frame {
                            opcode: OpCode::Error,
                            body,
                            ..
                        }) => {
                            let error_message = String::from_utf8_lossy(&body);
                            println!("Error executing query {}: {}", index + 1, error_message);
                        }
                        _ => println!("Query {} executed successfully", index + 1),
                    }
                }
                Err(e) => println!("Error reading line {}: {}", index + 1, e),
            }
        }
        println!("Finished processing all queries from queries.txt");
        Ok(())
    }

    fn manage_initial_frame(
        initial_frame: Frame,
        stream: &mut TcpStream,
        replicator_nodes: &Arc<Mutex<HashMap<String, Vec<String>>>>,
        id: &String,
        accounts: &Option<Arc<Vec<Account>>>,
        nodes: &Arc<Mutex<usize>>,
        nodes_i: &Arc<Mutex<Vec<String>>>,
    ) -> Result<(), Error> {
        match initial_frame.opcode {
            OpCode::Startup => {
                let frame: Frame = handle_authentication(accounts);
                send_encrypted_data(frame, stream)?;
            }
            OpCode::Query => {
                match Self::handle_client_query(
                    &initial_frame.body,
                    Arc::clone(replicator_nodes),
                    id,
                    accounts,
                    nodes,
                    nodes_i,
                    &false,
                ) {
                    Ok(response) => send_encrypted_data(response, stream)?,
                    Err(e) => {
                        let error_frame = handle_error(&format!("Error processing query: {:?}", e));
                        send_encrypted_data(error_frame, stream)?
                    }
                }
            }
            _ => {
                let error_frame = handle_error("Unexpected OpCode");
                send_encrypted_data(error_frame, stream)?
            }
        };
        Ok(())
    }

    fn manage_encrypted_farme(
        decrypted_message: String,
        replicator_nodes: &Arc<Mutex<HashMap<String, Vec<String>>>>,
        id: &String,
        stream: &mut TcpStream,
        accounts: &Option<Arc<Vec<Account>>>,
        nodes: &Arc<Mutex<usize>>,
        nodes_i: &Arc<Mutex<Vec<String>>>,
    ) -> Result<(), Error> {
        match string_to_frame(&decrypted_message) {
            Ok(frame) => match frame.opcode {
                OpCode::AuthResponse => {
                    let frame = verify_autentication(accounts, &frame.body);
                    send_encrypted_data(frame, stream)?;
                }
                OpCode::Query => {
                    match Self::handle_client_query(
                        &frame.body,
                        Arc::clone(replicator_nodes),
                        id,
                        accounts,
                        nodes,
                        nodes_i,
                        &false,
                    ) {
                        Ok(response) => send_encrypted_data(response, stream)?,
                        Err(e) => {
                            let error_frame =
                                handle_error(&format!("Error processing query: {:?}", e));
                            send_encrypted_data(error_frame, stream)?
                        }
                    }
                }
                _ => {
                    let error_frame = handle_error("Unexpected OpCode");
                    send_encrypted_data(error_frame, stream)?
                }
            },
            Err(e) => {
                let error_frame = handle_error(&format!("Error parsing frame: {:?}", e));
                send_encrypted_data(error_frame, stream)?
            }
        };
        Ok(())
    }

    fn initialize_neighbors(
        is_seed_node: bool,
        initial_neighbors: &mut Vec<String>,
        id: &String,
        node_connections: &mut HashMap<String, Vec<String>>,
        nodes: usize,
        neighbors: usize,
        id_seed_node: usize,
    ) -> io::Result<()> {
        if is_seed_node {
            for i in 1..=nodes {
                initial_neighbors.push(i.to_string());
            }
        } else {
            initial_neighbors.push(id_seed_node.to_string()); // seed
            initial_neighbors.push(id.clone()); // el mismo
            let mut rng = rand::thread_rng();
            while initial_neighbors.len() < neighbors {
                let rand = rng.gen_range(2..=nodes).to_string();
                if !initial_neighbors.contains(&rand)
                    && Self::can_add_connection(&*node_connections, &rand, neighbors)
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

    fn init_data(
        &self,
        id: &String,
        initialization_file: String,
        nodes: &Arc<Mutex<usize>>,
        nodes_i: &Arc<Mutex<Vec<String>>>,
    ) -> io::Result<()> {
        let current_dir = env::current_dir()?;
        let file_path = current_dir.join(initialization_file);
        let file = File::open(file_path)?;
        let reader = BufReader::new(file);
        for (index, line) in reader.lines().enumerate() {
            match line {
                Ok(query) => {
                    let query_bytes = query.into_bytes();
                    let query_length = query_bytes.len() as i32;
                    let mut body = query_length.to_be_bytes().to_vec();
                    body.extend_from_slice(&query_bytes);
                    match Self::handle_client_query(
                        &body,
                        Arc::clone(&self.replicator_nodes),
                        id,
                        &self.accounts,
                        nodes,
                        nodes_i,
                        &false,
                    ) {
                        Ok(Frame {
                            opcode: OpCode::Error,
                            body,
                            ..
                        }) => {
                            let error_message = String::from_utf8_lossy(&body);
                            println!("Error executing query {}: {}", index + 1, error_message);
                        }
                        _ => println!(),
                    }
                }
                Err(e) => println!("Error reading line {}: {}", index + 1, e),
            }
        }
        println!("Finished processing all queries");
        Ok(())
    }

    fn can_add_connection(
        node_connections: &HashMap<String, Vec<String>>,
        node_id: &str,
        neighbors: usize,
    ) -> bool {
        node_connections
            .get(node_id)
            .map_or(true, |connections| connections.len() < neighbors - 2)
    }

    /// Loads accounts from the specified file and
    /// stores them in the `accounts` field as a shared reference.
    pub fn load_accounts(&mut self, path_accounts_file: String) -> io::Result<()> {
        let accounts: Vec<Account> = Account::load(&path_accounts_file)?;
        self.accounts = Some(Arc::new(accounts));
        Ok(())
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
        self.start_node_monitoring()?;
        self.start_sampling()?;
        self.start_state_synchronization()?;
        self.start_connection_handler()
    }

    fn start_state_synchronization(&self) -> io::Result<()> {
        let gossip_digest = Arc::clone(&self.gossip_digest);
        let nodes_count = Arc::clone(&self.nodes);
        let inactive_nodes = Arc::clone(&self.inactive_nodes);

        thread::spawn(move || -> io::Result<()> {
            loop {
                thread::sleep(Duration::from_millis(500));
                if let Ok(digest_guard) = gossip_digest.lock() {
                    let total_in_digest = digest_guard.len();
                    let inactive_in_digest: Vec<String> = digest_guard
                        .iter()
                        .filter(|(_, digest)| !digest.state)
                        .map(|(id, _)| id.clone())
                        .collect();

                    if let Ok(mut nodes) = nodes_count.lock() {
                        if *nodes != total_in_digest {
                            *nodes = total_in_digest;
                        }
                    }

                    if let Ok(mut inactive) = inactive_nodes.lock() {
                        if *inactive != inactive_in_digest {
                            *inactive = inactive_in_digest;
                        }
                    }
                }
            }
        });

        Ok(())
    }

    fn start_connection_handler(&self) -> io::Result<()> {
        let listener = Arc::clone(&self.listener);
        let id = Arc::clone(&self.id);
        let gossip_digest = Arc::clone(&self.gossip_digest);
        let sender = self.message_sender.clone();
        let replicator_nodes = Arc::clone(&self.replicator_nodes);
        let accounts: Option<Arc<Vec<Account>>> = self.accounts.as_ref().map(Arc::clone);
        let nodes = Arc::clone(&self.nodes);
        let inactive_nodes = Arc::clone(&self.inactive_nodes);
        let neighbors = Arc::clone(&self.neighbors);
        let node_connections = Arc::clone(&self.node_connections);

        thread::spawn(move || {
            for stream in listener.incoming() {
                match stream {
                    Ok(stream) => {
                        let id = Arc::clone(&id);
                        let digest = Arc::clone(&gossip_digest);
                        let sender = sender.clone();
                        let rep_nodes = Arc::clone(&replicator_nodes);
                        let accounts: Option<Arc<Vec<Account>>> = accounts.as_ref().map(Arc::clone);
                        let neigh = Arc::clone(&neighbors);
                        let node_connect = Arc::clone(&node_connections);
                        let total_count = Arc::clone(&nodes);
                        let inactive = Arc::clone(&inactive_nodes);

                        thread::spawn(move || {
                            let node_info = (&id, &total_count, &inactive);
                            if Self::handle_connection(
                                stream,
                                &digest,
                                &sender,
                                &rep_nodes,
                                &accounts,
                                node_info,
                                &neigh,
                                &node_connect,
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
        let configuration: &Configuration = &self.configuration;
        let replication_factor: usize = configuration
            .get::<usize>("replication_factor")
            .unwrap_or(3);

        thread::spawn(move || loop {
            thread::sleep(Duration::from_secs(1));

            let _ = send_syn_to_random_nodes(&gossip_digest, &id, &neighbors, &replication_factor);
        });
        Ok(())
    }

    fn start_discovery(&self) -> io::Result<()> {
        let gossip_digest = Arc::clone(&self.gossip_digest);
        let id = Arc::clone(&self.id);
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
                thread::sleep(Duration::from_secs(1));
                Self::print_state(&gossip_digest, &id, is_seed_node, &neighbors)?;
            }
        });
        Ok(())
    }

    fn start_node_monitoring(&self) -> io::Result<()> {
        let gossip_digest = Arc::clone(&self.gossip_digest);
        let replicator_nodes = Arc::clone(&self.replicator_nodes);
        let node_id = Arc::clone(&self.id);
        let last_known_inactive = Arc::new(Mutex::new(Vec::<String>::new()));
        let node_count: Arc<Mutex<usize>> = Arc::new(Mutex::new(
            self.configuration.get::<usize>("nodes").unwrap_or(8),
        ));
        let accounts = None;

        thread::spawn(move || -> io::Result<()> {
            loop {
                thread::sleep(Duration::from_secs(3));

                let digest_guard = gossip_digest.lock().map_err(|e| {
                    io::Error::new(io::ErrorKind::Other, format!("Lock error: {:?}", e))
                })?;

                let total_nodes: usize = digest_guard.len();
                let new_inactive_nodes: Vec<String> = digest_guard
                    .iter()
                    .filter(|(id, digest)| !digest.state && *id != "1")
                    .map(|(id, _)| id.clone())
                    .collect();

                if let Ok(mut last_inactive) = last_known_inactive.lock() {
                    if let Ok(mut last_nodes_count) = node_count.lock() {
                        if *last_inactive != new_inactive_nodes || *last_nodes_count < total_nodes {
                            Self::update_replicators(
                                &replicator_nodes,
                                &new_inactive_nodes,
                                total_nodes,
                            )?;
                            if *node_id == "1" {
                                for node in &new_inactive_nodes {
                                    if !last_inactive.contains(node) {
                                        Self::write_to_log("NODE_DOWN", node, "El nodo se cayó")?;
                                        Self::notify_dead_node(node, &digest_guard)?;
                                    }
                                }

                                for node in &*last_inactive {
                                    if !new_inactive_nodes.contains(node) {
                                        Self::write_to_log("NODE_UP", node, "El nodo se levantó")?;
                                    }
                                }

                                *last_inactive = new_inactive_nodes.clone();
                                *last_nodes_count = total_nodes;

                                Self::clear_node_directories(&node_id, &new_inactive_nodes)?;
                                Self::update_node_files(
                                    &node_id,
                                    &new_inactive_nodes,
                                    &replicator_nodes,
                                )?;

                                let temp_nodes = Arc::new(Mutex::new(total_nodes));
                                let temp_inactive =
                                    Arc::new(Mutex::new(new_inactive_nodes.clone()));

                                if let Err(e) = Self::execute_queries_from_file(
                                    &replicator_nodes,
                                    &node_id,
                                    &accounts,
                                    &temp_nodes,
                                    &temp_inactive,
                                ) {
                                    println!("Error executing queries from file: {}", e);
                                }
                            }
                        }
                    }
                }

                drop(digest_guard);
            }
        });

        Ok(())
    }

    fn notify_dead_node(
        dead_node: &str,
        gossip_digest: &HashMap<String, GossipDigest>,
    ) -> io::Result<()> {
        for (node_id, digest) in gossip_digest.iter() {
            let direction_node = BASE_IP_ADDRESS.to_owned() + node_id;
            let address = format!("{}:{}", direction_node, BASE_PORT);
            if digest.state && node_id != "1" {
                if let Ok(mut stream) = TcpStream::connect(address) {
                    let message = format!("{}/1/DEAD_NODE/0", dead_node);
                    let encrypted_data = encrypt_message(&message);
                    if let Err(e) = stream.write_all(&encrypted_data) {
                        eprintln!("Failed to notify node {} about dead node: {}", node_id, e);
                    }
                }
            }
        }
        Ok(())
    }

    fn clear_file_content(file_name: &str) -> io::Result<()> {
        let file_path = PathBuf::from("../files").join(file_name);

        if !file_path.exists() {
            return Err(io::Error::new(
                io::ErrorKind::NotFound,
                format!("No se pudo encontrar el archivo {}", file_name),
            ));
        }

        std::fs::write(&file_path, "")?;

        Ok(())
    }

    fn clear_node_directories(node_id: &str, _inactive_nodes: &[String]) -> io::Result<()> {
        if node_id == "1" {
            let base_path = PathBuf::from("tablas");
            if base_path.exists() {
                println!("Borrando directorios de nodos para recreación");

                // Crear un directorio temporal para la transición
                let temp_path = base_path.with_extension("temp");
                if temp_path.exists() {
                    std::fs::remove_dir_all(&temp_path)?;
                }
                std::fs::create_dir_all(&temp_path)?;

                // Borrar los directorios existentes
                for entry in std::fs::read_dir(&base_path)? {
                    if let Ok(entry) = entry {
                        if let Some(dir_name) = entry.file_name().to_str() {
                            if dir_name.starts_with("nodo") {
                                std::fs::remove_dir_all(entry.path())?;
                            }
                        }
                    }
                }

                // Limpiar el directorio temporal
                std::fs::remove_dir_all(&temp_path)?;
            }
        }
        Ok(())
    }

    fn update_node_files(
        node_id: &String,
        _inactive_nodes: &[String],
        replicator_nodes: &Arc<Mutex<HashMap<String, Vec<String>>>>,
    ) -> io::Result<()> {
        if node_id != "1" {
            return Ok(());
        }

        let seguimiento_header =
            "flight_number,fuel,speed,coordenates,origin,destiny,date,last_updated\n";
        let estado_header = "flight_number,status,origin,destiny,date,last_updated\n";

        let replicators = replicator_nodes
            .lock()
            .map_err(|e| io::Error::new(io::ErrorKind::Other, format!("Lock error: {:?}", e)))?;

        let base_path = PathBuf::from("tablas");
        std::fs::create_dir_all(&base_path)?;

        // Crear todos los archivos de una vez
        for (node_id, rep_ids) in replicators.iter() {
            let node_path = base_path.join(format!("nodo{}", node_id));
            std::fs::create_dir_all(&node_path)?;

            let mut ids_to_process = vec![node_id.clone()];
            ids_to_process.extend(rep_ids.iter().cloned());

            for id in ids_to_process {
                // Crear archivos usando OpenOptions para asegurar escritura atómica
                Self::create_file_with_header(
                    &node_path,
                    &format!("seguimientoVuelos{}.csv", id),
                    seguimiento_header,
                )?;
                Self::create_file_with_header(
                    &node_path,
                    &format!("estadoVuelosOrigen{}.csv", id),
                    estado_header,
                )?;
                Self::create_file_with_header(
                    &node_path,
                    &format!("estadoVuelosDestino{}.csv", id),
                    estado_header,
                )?;
            }
        }

        println!("Directorios y archivos recreados exitosamente");
        Ok(())
    }

    fn create_file_with_header(path: &PathBuf, filename: &str, header: &str) -> io::Result<()> {
        let file_path = path.join(filename);
        let mut file = OpenOptions::new()
            .write(true)
            .create(true)
            .truncate(true)
            .open(file_path)?;

        file.write_all(header.as_bytes())?;
        file.sync_all()?;

        Ok(())
    }

    fn update_replicators(
        replicator_nodes: &Arc<Mutex<HashMap<String, Vec<String>>>>,
        inactive_nodes: &[String],
        total_nodes: usize,
    ) -> io::Result<()> {
        let mut replicators = replicator_nodes
            .lock()
            .map_err(|e| io::Error::new(io::ErrorKind::Other, format!("Lock error: {:?}", e)))?;

        let inactive_set: HashSet<String> = inactive_nodes.iter().cloned().collect();
        replicators.clear();

        for i in 1..=total_nodes {
            let current = i.to_string();
            if !inactive_set.contains(&current) {
                let mut rep_list = Vec::new();

                let mut next = i + 1;
                if next > total_nodes {
                    next = 1;
                }
                while inactive_set.contains(&next.to_string()) {
                    next += 1;
                    if next > total_nodes {
                        next = 1;
                    }
                    if next == i {
                        break;
                    }
                }

                let mut prev = if i == 1 { total_nodes } else { i - 1 };
                while inactive_set.contains(&prev.to_string()) {
                    prev = if prev == 1 { total_nodes } else { prev - 1 };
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

                replicators.insert(current, rep_list);
            }
        }
        println!("NUEVOS REPLICADORES: {:?}", replicators);
        Ok(())
    }

    fn start_sampling(&self) -> io::Result<()> {
        let neighbors = Arc::clone(&self.neighbors);
        let id = Arc::clone(&self.id);
        let node_connections = Arc::clone(&self.node_connections);
        let is_seed_node = self.is_seed_node;
        let id_seed_node: usize = self.configuration.get::<usize>("id_seed_node").unwrap_or(1);
        let nodes = Arc::clone(&self.nodes);
        let inactive_nodes = Arc::clone(&self.inactive_nodes);

        let previous_inactive = Arc::new(Mutex::new(Vec::<String>::new()));
        let prev_inactive_clone = Arc::clone(&previous_inactive);

        thread::spawn(move || -> io::Result<()> {
            let mut rng = rand::thread_rng();
            loop {
                thread::sleep(Duration::from_secs(8));

                if is_seed_node {
                    continue;
                }

                // Obtener todos los locks necesarios de una vez
                let total_nodes = match nodes.lock() {
                    Ok(guard) => *guard,
                    Err(_) => continue,
                };

                let inactive = match inactive_nodes.lock() {
                    Ok(guard) => guard.clone(),
                    Err(_) => continue,
                };

                let mut prev_inactive_guard = match prev_inactive_clone.lock() {
                    Ok(guard) => guard,
                    Err(_) => continue,
                };

                // Soltar los locks lo antes posible
                let new_inactive: Vec<String> = inactive
                    .iter()
                    .filter(|node| !prev_inactive_guard.contains(node))
                    .cloned()
                    .collect();

                *prev_inactive_guard = inactive.clone();
                drop(prev_inactive_guard); // Soltar el lock explícitamente

                // Obtener los neighbors sin mantener el lock por mucho tiempo
                let replace = {
                    match neighbors.lock() {
                        Ok(n_guard) => n_guard
                            .iter()
                            .filter(|&n| *n != *id && *n != id_seed_node.to_string())
                            .cloned()
                            .collect::<Vec<String>>(),
                        Err(_) => continue,
                    }
                };

                if !new_inactive.is_empty() {
                    let mut current_neighbors = replace.clone();
                    if !current_neighbors.is_empty() && !new_inactive.is_empty() {
                        *current_neighbors.last_mut().unwrap() = new_inactive[0].clone();
                    }

                    // Actualizar neighbors y connections de manera atómica
                    if let (Ok(n_guard), Ok(gard)) = (neighbors.lock(), node_connections.lock()) {
                        replace_neighbors(replace, current_neighbors, n_guard, gard, &id);
                    }
                } else {
                    let new_neigh = generate_rand_neighbors(&mut rng, &id, &total_nodes, &inactive);

                    // Actualizar neighbors y connections de manera atómica
                    if let (Ok(n_guard), Ok(gard)) = (neighbors.lock(), node_connections.lock()) {
                        replace_neighbors(replace, new_neigh, n_guard, gard, &id);
                    }
                }
            }
        });
        Ok(())
    }

    fn handle_connection(
        mut stream: TcpStream,
        digest: &Arc<Mutex<HashMap<String, GossipDigest>>>,
        sender: &Sender<(String, String)>,
        rep_nodes: &Arc<Mutex<HashMap<String, Vec<String>>>>,
        accounts: &Option<Arc<Vec<Account>>>,
        node_count: (&Arc<String>, &Arc<Mutex<usize>>, &Arc<Mutex<Vec<String>>>),
        neighbors: &Arc<Mutex<Vec<String>>>,
        node_connections: &Arc<Mutex<HashMap<String, Vec<String>>>>,
    ) -> io::Result<()> {
        let mut buffer = [0; 1024];
        let (id, nodes, nodes_i) = node_count;
        let node_info = (nodes, nodes_i);
        let size = stream.read(&mut buffer)?;
        if size == 0 {
            return Ok(());
        }
        let encrypted_data = &buffer[..size];
        let decrypted_message = decrypt_message(encrypted_data);
        Self::match_connections(
            decrypted_message,
            rep_nodes,
            stream,
            id,
            accounts,
            node_info,
            digest,
            sender,
            neighbors,
            node_connections,
        )
    }

    fn handle_client_connection(
        stream: &mut TcpStream,
        rep_nodes: Arc<Mutex<HashMap<String, Vec<String>>>>,
        frame: Frame,
        id: &String,
        accounts: &Option<Arc<Vec<Account>>>,
        nodes: &Arc<Mutex<usize>>,
        nodes_i: &Arc<Mutex<Vec<String>>>,
    ) -> io::Result<()> {
        Self::manage_initial_frame(frame, stream, &rep_nodes, id, accounts, nodes, nodes_i)?;
        loop {
            let mut buffer = [0; 1024];
            match stream.read(&mut buffer) {
                Ok(0) => {
                    return Ok(());
                }
                Ok(size) => {
                    let decrypted = decrypt_message(&buffer[..size]);
                    Self::manage_encrypted_farme(
                        decrypted, &rep_nodes, id, stream, accounts, nodes, nodes_i,
                    )?;
                }
                Err(e) => {
                    return Err(e);
                }
            }
        }
    }

    fn handle_node_connection(
        stream: &mut TcpStream,
        gossip_digest: &Arc<Mutex<HashMap<String, GossipDigest>>>,
        id: &Arc<String>,
        sender: &Sender<(String, String)>,
        initial_message: &str,
        neighbors: &Arc<Mutex<Vec<String>>>,
        node_connections: &Arc<Mutex<HashMap<String, Vec<String>>>>,
        node_info: NodeInfo,
    ) -> io::Result<()> {
        Self::process_node_message(
            stream,
            gossip_digest,
            id,
            sender,
            initial_message,
            neighbors,
            node_connections,
            node_info,
        )?;
        loop {
            let mut buffer = [0; 1024];
            let size = stream.read(&mut buffer)?;
            if size == 0 {
                break;
            }
            let encrypted_data = &buffer[..size];
            let decrypted_message = decrypt_message(encrypted_data);
            Self::process_node_message(
                stream,
                gossip_digest,
                id,
                sender,
                &decrypted_message,
                neighbors,
                node_connections,
                node_info,
            )?;
        }
        Ok(())
    }

    // ************************************************** EJECUCION Y MENEJO DE QUERYS *****************************************************************************************

    /// Process client queries (SELECT, INSERT, CREATE TABLE, DELETE, UPDATE) and executes them
    /// with permission checking and read repairs for SELECT operations.
    /// Returns a Frame with the query result or error message
    pub fn handle_client_query(
        body: &[u8],
        rep_n: Arc<Mutex<HashMap<String, Vec<String>>>>,
        id: &String,
        accounts: &Option<Arc<Vec<Account>>>,
        nodes: &Arc<Mutex<usize>>,
        nodes_i: &Arc<Mutex<Vec<String>>>,
        from_queries_file: &bool,
    ) -> io::Result<Frame> {
        let (query, t_type, perms) = match parse_client_query(body, accounts.clone()) {
            Ok(value) => value,
            Err(value) => return value,
        };
        let condition: String = extract_where_clause(&query);
        let val = extract_values_from_condition(&condition);
        let node_info = (nodes, nodes_i);
        let result = if query.contains("SELECT") {
            if let Some(error_frame) = perms.error_permissions_are_none() {
                return error_frame;
            }
            Self::execute_repair(&query, &val, &rep_n, t_type, id, nodes, nodes_i)?;
            let (result, _) =
                Self::execute_select(&query, &val, &rep_n, t_type, id, nodes, nodes_i)?;
            Ok(result)
        } else if query.contains("INSERT") {
            Self::process_insert_query(&perms, &query, &rep_n, id, nodes, nodes_i)
        } else if query.contains("CREATE TABLE") {
            if let Some(error_frame) = perms.error_permissions_are_not_write() {
                return error_frame;
            }
            Ok(Self::execute_create(&query, id, nodes, nodes_i))
        } else if query.contains("DELETE") {
            Self::exe_delete_query(&perms, &query, id, &rep_n, t_type, val, node_info)
        } else if query.contains("UPDATE") {
            if let Some(error_frame) = perms.error_permissions_are_not_write() {
                return error_frame;
            }
            Ok(Self::handle_update(
                query.clone(),
                rep_n,
                t_type,
                id,
                nodes,
                nodes_i,
            )?)
        } else {
            Ok(handle_error(&ErrorCql::InvalidSyntax.to_string()))
        };

        // Si la query fue exitosa y no es SELECT ni CREATE TABLE, guardamos la query
        if let Ok(frame) = &result {
            if !from_queries_file
                && frame.opcode != OpCode::Error
                && !query.contains("SELECT")
                && !query.contains("CREATE TABLE")
                && !(query.contains("seguimientoVuelos") && query.contains("UPDATE"))
            {
                if let Err(e) = Self::log_query_to_file(&query) {
                    println!("Error logging query: {}", e);
                }
            }
        }

        result
    }

    fn log_query_to_file(query: &str) -> io::Result<()> {
        let mut file = OpenOptions::new()
            .create(true)
            .append(true)
            .open("queries.txt")?;
        writeln!(file, "{}", query)?;
        Ok(())
    }

    fn insert_both_table(
        query: &str,
        table_name: &str,
        rep_nodes: &Arc<Mutex<HashMap<String, Vec<String>>>>,
        id: &str,
        nodes: &Arc<Mutex<usize>>,
        nodes_i: &Arc<Mutex<Vec<String>>>,
    ) -> io::Result<()> {
        let columns = vec!["flight_number", "origin", "destiny", "date"];
        let values = parse_values_from_insert(query, &columns);

        if values.len() < 4 {
            return Ok(());
        }
        if !values.is_empty() {
            let sync_query = Self::generate_both_query(table_name, &values);
            if !sync_query.is_empty() {
                Self::handle_insert(&sync_query, rep_nodes, id, nodes, nodes_i)?;
            }
        }
        Ok(())
    }

    fn generate_both_query(table_name: &str, values: &[String]) -> String {
        if values.len() < 4 {
            return String::new();
        }
        let mut rng: rand::prelude::ThreadRng = rand::thread_rng();
        let lat: f64 = rng.gen_range(-90.0..90.0);
        let lon: f64 = rng.gen_range(-180.0..180.0);

        match table_name {
            "estadoVuelos" => format!(
                "INSERT INTO estadoVuelos (flight_number, status, origin, destiny, date) \
                 VALUES ('{}', 'on time', '{}', '{}', '{}')",
                values[0],
                values[1],
                values[2],
                values[3]
            ),
            "seguimientoVuelos" => format!(
                "INSERT INTO seguimientoVuelos (flight_number, fuel, speed, coordenates, origin, destiny, date) \
                 VALUES ('{}', 100, 800, '{}:{}', '{}', '{}', '{}')",
                 values[0],
                 lat,
                 lon,
                 values[1],
                 values[2],
                 values[3]
            ),
            _ => String::new()
        }
    }

    fn delete_from_table(
        query: &str,
        target_table: &str,
        rep_nodes: &Arc<Mutex<HashMap<String, Vec<String>>>>,
        id: &String,
        result: &str,
        values: &[String],
        node_info: NodeInfo,
    ) -> io::Result<()> {
        if query.contains("seguimientoVuelos") {
            Self::handle_seguimiento_delete(
                result,
                target_table,
                rep_nodes,
                id,
                values,
                node_info,
            )?;
        } else if query.contains("estadoVuelos") {
            Self::handle_estado_delete(target_table, rep_nodes, id, result, values, node_info)?;
        }

        Ok(())
    }

    fn handle_seguimiento_delete(
        result: &str,
        target_table: &str,
        rep_nodes: &Arc<Mutex<HashMap<String, Vec<String>>>>,
        id: &String,
        values: &[String],
        node_info: NodeInfo,
    ) -> io::Result<()> {
        let lines: Vec<&str> = result.lines().collect();
        if lines.len() < 2 {
            return Ok(());
        }
        for line in lines.iter().skip(1) {
            let fields: Vec<&str> = line.split(',').collect();
            if fields.len() >= 7 {
                let flight_number = fields[0];
                let origin = fields[4];
                let date = fields[6];
                let delete_query = format!(
                    "DELETE FROM {} WHERE origin = '{}' AND date = '{}'",
                    target_table, origin, date
                );
                let result_str = &mut result.to_string();
                Self::handle_delete(
                    &delete_query,
                    rep_nodes,
                    0,
                    id,
                    values,
                    result_str,
                    node_info,
                )?;
                Self::delete_from_file("seguimientoVuelos.txt", flight_number)?;
                Self::delete_from_file("estadoVuelos.txt", flight_number)?;
            }
        }
        Ok(())
    }

    fn handle_estado_delete(
        target_table: &str,
        rep_nodes: &Arc<Mutex<HashMap<String, Vec<String>>>>,
        id: &String,
        result: &str,
        values: &[String],
        node_info: NodeInfo,
    ) -> io::Result<()> {
        let lines: Vec<&str> = result.lines().collect();
        if lines.len() < 2 {
            return Ok(());
        }
        for line in lines.iter().skip(1) {
            let fields: Vec<&str> = line.split(',').collect();
            if !fields.is_empty() {
                let flight_number = fields[0];

                let delete_query = format!(
                    "DELETE FROM {} WHERE flight_number = '{}'",
                    target_table, flight_number
                );
                let result_str = &mut result.to_string();
                Self::handle_delete(
                    &delete_query,
                    rep_nodes,
                    2,
                    id,
                    values,
                    result_str,
                    node_info,
                )?;
                Self::delete_from_file("seguimientoVuelos.txt", flight_number)?;
                Self::delete_from_file("estadoVuelos.txt", flight_number)?;
            }
        }
        Ok(())
    }

    fn delete_from_file(file_name: &str, value_to_delete: &str) -> io::Result<()> {
        let file_path = PathBuf::from("../files").join(file_name);
        if !file_path.exists() {
            return Err(io::Error::new(
                io::ErrorKind::NotFound,
                format!("Could not find {}", file_name),
            ));
        }

        let content = std::fs::read_to_string(&file_path)?;
        let updated_content: String = content
            .lines()
            .filter(|line| line.trim() != value_to_delete)
            .collect::<Vec<&str>>()
            .join("\n");

        std::fs::write(&file_path, updated_content)?;
        Ok(())
    }

    fn execute_select(
        query: &str,
        values: &[String],
        replicator_nodes: &Arc<Mutex<HashMap<String, Vec<String>>>>,
        t_type: i32,
        id: &str,
        nodes: &Arc<Mutex<usize>>,
        nodes_i: &Arc<Mutex<Vec<String>>>,
    ) -> io::Result<(Frame, String)> {
        let mut total_register_str = String::new();
        let mut r_body = Vec::new();
        let mut combined_values = Vec::new();
        values_to_hash(values, query, &mut combined_values);
        check_value_to_hash(&mut combined_values);

        let mut processed_ids = HashSet::new();
        for (index, value) in combined_values.into_iter().enumerate() {
            let id_with_data = hashing(&value, nodes, &nodes_i);
            let details = &format!("Hashing para los valores: {:?}", value);
            let _ = Self::write_to_log("HASH", &id_with_data.to_string(), details);
            if !processed_ids.insert(id_with_data) {
                continue; //si no esta id lo inserta en el hash para ver si esta repetido
            }
            let replicators = replicator_nodes
                .lock()
                .map_err(
                    |e: std::sync::PoisonError<MutexGuard<'_, HashMap<String, Vec<String>>>>| {
                        io::Error::new(io::ErrorKind::Other, format!("Lock error: {:?}", e))
                    },
                )?
                .clone();
            let mut register = if id_with_data.to_string() == id {
                let id = id.to_string();
                query_locally(query, &mut r_body, t_type, &id, index, nodes, nodes_i).1
            } else {
                Self::send_query_to_node(id_with_data, query, &replicators, index, t_type)
            };
            register.push('\n');
            total_register_str = total_register_str + &register;
        }
        r_body = Vec::new(); // limpiamos el result para el registro total
        r_body.extend_from_slice(&(2i32).to_be_bytes());
        let frame_response = Self::handle_response(&total_register_str, &mut r_body);
        Ok((frame_response, total_register_str))
    }

    fn execute_create(
        query: &str,
        id: &String,
        nodes: &Arc<Mutex<usize>>,
        nodes_i: &Arc<Mutex<Vec<String>>>,
    ) -> Frame {
        let mut result_body = Vec::new();
        let mut modified_query = String::new();
        result_body.extend_from_slice(&(6i32).to_be_bytes());
        choose_table_type(query, &mut modified_query, id);
        let mut query_parts = prepare_query_for_parser(&modified_query);

        match parser(&mut query_parts) {
            Ok(parsed_query) => match execute_query(parsed_query, nodes, nodes_i) {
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

    fn execute_insert(
        query: &str,
        replicator_nodes: &Arc<Mutex<HashMap<String, Vec<String>>>>,
        id: &String,
        t_type: i32,
        node_info: NodeInfo,
    ) -> io::Result<Option<Frame>> {
        let mut r_body = Vec::new();
        let (nodes, nodes_i) = node_info;
        let frame = match extract_values_insert(query, t_type) {
            Ok(value) => {
                let id_hash = hashing(&value, nodes, nodes_i);
                println!(
                    "ID QUE DIO EL HASH: {:?} PARA LOS VALORES: {:?}",
                    id_hash, value
                );

                let rep = replicator_nodes
                    .lock()
                    .map_err(|e| {
                        io::Error::new(io::ErrorKind::Other, format!("Lock error: {:?}", e))
                    })?
                    .clone();
                r_body.extend_from_slice(&(5i32).to_be_bytes());
                Self::manage_query_exe(id_hash, id, query, &mut r_body, t_type, &rep, node_info)?
                    .expect("No Valid Frame, return None")
            }
            Err(e) => {
                return Ok(Some(handle_error(&e.to_string())));
            }
        };
        r_body.extend_from_slice(&(1i32).to_be_bytes()); // kind 1 (void)
        Ok(Some(frame))
    }

    fn execute_delete(
        query: &str,
        replicator_nodes: &Arc<Mutex<HashMap<String, Vec<String>>>>,
        id: &String,
        values: &[String],
        table_type: i32,
        node_info: NodeInfo,
    ) -> io::Result<Option<Frame>> {
        Self::execute_changes(
            query,
            replicator_nodes,
            id,
            values,
            table_type,
            b"Error executing delete",
            node_info,
        )
    }

    fn execute_update(
        query: &str,
        replicator_nodes: &Arc<Mutex<HashMap<String, Vec<String>>>>,
        id: &String,
        values: &[String],
        table_type: i32,
        node_info: NodeInfo,
    ) -> io::Result<Option<Frame>> {
        Self::execute_changes(
            query,
            replicator_nodes,
            id,
            values,
            table_type,
            b"Error executing update",
            node_info,
        )
    }

    fn execute_changes(
        query: &str,
        replicator_nodes: &Arc<Mutex<HashMap<String, Vec<String>>>>,
        id: &String,
        values: &[String],
        t_type: i32,
        error_msg: &[u8],
        node_info: NodeInfo,
    ) -> io::Result<Option<Frame>> {
        let mut r_body = Vec::new();
        let mut combined_values = Vec::new();
        let mut processed_nodes = HashSet::new();
        let (nodes, nodes_i) = node_info;
        values_to_hash(values, query, &mut combined_values);
        check_value_to_hash(&mut combined_values);

        let mut frame = Frame::new(OpCode::Error, error_msg.to_vec());
        for value in combined_values {
            let id_hash = hashing(&value, nodes, &nodes_i);
            if !processed_nodes.insert(id_hash) {
                continue;
            }
            let rep = replicator_nodes
                .lock()
                .map_err(|e| io::Error::new(io::ErrorKind::Other, format!("Lock error: {:?}", e)))?
                .clone();
            r_body.extend_from_slice(&(5i32).to_be_bytes());
            frame =
                Self::manage_query_exe(id_hash, id, query, &mut r_body, t_type, &rep, node_info)?
                    .expect("No Valid Frame, return None");
        }
        Ok(Some(frame))
    }

    fn manage_query_exe(
        id_with_data: usize,
        id: &String,
        query: &str,
        result_b: &mut Vec<u8>,
        t_type: i32,
        rep: &HashMap<String, Vec<String>>,
        node_info: NodeInfo,
    ) -> io::Result<Option<Frame>> {
        let (nodes, nodes_i) = node_info;
        if &id_with_data.to_string() == id {
            let frame = query_locally(query, result_b, t_type, id, 0, nodes, nodes_i).0; // caso de que se debe insertar el nodo en el mismo id que el hash genera
            replicate_query(query, rep, &id_with_data.to_string(), t_type)?;
            return Ok(Some(frame));
        }
        let buffer = Self::send_query_to_node(id_with_data, query, rep, 0, t_type);
        let frame_response = Self::handle_response(&buffer, result_b);
        replicate_query(query, rep, &id_with_data.to_string(), t_type)?;
        Ok(Some(frame_response))
    }

    fn send_query_to_node(
        id: usize,
        query: &str,
        replicator_nodes: &HashMap<String, Vec<String>>,
        index: usize,
        table_type: i32,
    ) -> String {
        let direction_node = BASE_IP_ADDRESS.to_owned() + id.to_string().as_str();
        let address: String = format!("{}:{}", direction_node, BASE_PORT);
        let buffer = [0; 1024];
        let stream = TcpStream::connect(address);
        match stream {
            Ok(mut stream) => {
                stream.set_write_timeout(Some(Duration::from_secs(2))).ok();
                stream.set_read_timeout(Some(Duration::from_secs(2))).ok();
                let message = format!("{}/{}/QUERY/{}/{}", id, 0, query, table_type);
                let encrypted_data: Vec<u8> = encrypt_message(&message);
                if let Err(e) = stream.write_all(&encrypted_data) {
                    eprintln!("Failed to send query to Node {}: {}", id, e);
                    return format!("{}/0/QUERY_ERROR/Failed to send query", id);
                }
                Self::read_response(stream, buffer, id, index)
            }
            Err(e) => Self::handle_dead_node(query, id, replicator_nodes, table_type, e, index),
        }
    }

    fn handle_response(response: &str, result_body: &mut Vec<u8>) -> Frame {
        let parts: Vec<&str> = response.split('/').collect();
        if parts.is_empty() || (parts.len() == 1 && parts[0].is_empty()) {
            return handle_error(&ErrorCql::InvalidSyntax.to_string());
        }
        if parts.len() < 4 {
            return handle_error(&format!("Invalid response format: {:?}", parts));
        }
        if parts[2] == "QUERY_RESULT" {
            let result = parts[3..].join("/");
            process_query_result(&result, result_body)
        } else {
            let error_msg = if parts.len() > 3 {
                parts[3..].join("/")
            } else {
                "Unknown error".to_string()
            };
            handle_error(&error_msg)
        }
    }

    fn process_node_message(
        stream: &mut TcpStream,
        gossip_digest: &Arc<Mutex<HashMap<String, GossipDigest>>>,
        id: &String,
        _sender: &Sender<(String, String)>,
        message: &str,
        neighbors: &Arc<Mutex<Vec<String>>>,
        node_connections: &Arc<Mutex<HashMap<String, Vec<String>>>>,
        node_info: NodeInfo,
    ) -> io::Result<()> {
        let parts: Vec<&str> = message.split('/').collect();
        if parts.len() >= 4 {
            let node_id = parts[0].to_string();
            let message_type = parts[2];
            let mut table_type = 0;
            read_table_type(message_type, &parts, &mut table_type);
            let mut gossip_digest_guard = gossip_digest.lock().map_err(|e| {
                io::Error::new(io::ErrorKind::Other, format!("Lock error: {:?}", e))
            })?;

            if let Some(digest) = gossip_digest_guard.get_mut(&node_id) {
                digest.last_updated = Instant::now();
            }
            Self::handle_message_type(
                (message_type, parts, message),
                (node_id, id),
                (stream, table_type),
                (gossip_digest_guard, gossip_digest),
                neighbors,
                node_connections,
                node_info,
            )?;
        }
        Ok(())
    }

    fn clear_db(
        id: &String,
        query: &str,
        replicator_nodes: &Arc<Mutex<HashMap<String, Vec<String>>>>,
        node_info: NodeInfo,
    ) -> io::Result<Frame> {
        let (nodes, nodes_i) = node_info;
        let result_b = &mut Vec::new();
        result_b.extend_from_slice(&(5i32).to_be_bytes());
        let mut frame = Frame::new(OpCode::Result, result_b.to_vec());
        let rep = replicator_nodes
            .lock()
            .map_err(|e| io::Error::new(io::ErrorKind::Other, format!("Lock error: {:?}", e)))?;
        let (pk_origin, pk_destiny) = match is_pk_destiny_or_origin(query) {
            Ok(value) => value,
            Err(value) => return value,
        };

        // Hacemos lock para obtener los valores
        let nodes_count = nodes
            .lock()
            .map_err(|e| io::Error::new(io::ErrorKind::Other, format!("Lock error: {:?}", e)))?;
        let inactive_nodes = nodes_i
            .lock()
            .map_err(|e| io::Error::new(io::ErrorKind::Other, format!("Lock error: {:?}", e)))?;
        let id_info = (pk_origin, pk_destiny, id);
        let guard_node_count = (nodes_count, inactive_nodes);
        Self::query_for_pk(
            guard_node_count,
            id_info,
            query,
            result_b,
            rep,
            node_info,
            &mut frame,
        )?;

        if let Err(e) = clear_files("../files") {
            return Ok(handle_error(&e.to_string()));
        }
        Ok(frame)
    }

    fn look_for_register(
        query: &str,
        values: &mut Vec<String>,
        replicator_nodes: &Arc<Mutex<HashMap<String, Vec<String>>>>,
        table_type: i32,
        id: &str,
        node_info: NodeInfo,
    ) -> Result<(), Error> {
        let query_select = query_to_select(query);
        let (nodes, nodes_i) = node_info;

        let select_result_frame = Self::execute_select(
            &query_select,
            &*values,
            replicator_nodes,
            table_type,
            id,
            nodes,
            nodes_i,
        );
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

    fn handle_delete(
        query: &str,
        reps: &Arc<Mutex<HashMap<String, Vec<String>>>>,
        table_type: i32,
        id: &String,
        values: &[String],
        result: &mut String,
        node_info: NodeInfo,
    ) -> Result<Frame, Error> {
        let query_select = query_to_select(query);
        let val = values.to_vec();
        Self::look_both_tables(query, result, query_select, val, reps, id, node_info)?;

        let condition = extract_where_clause(query);
        let mut values = extract_values_from_condition(&condition);
        if table_type == 1 || table_type == 0 {
            Self::look_for_register(query, &mut values, reps, table_type, id, node_info)?;
        }
        let (pk_origin, pk_destiny) = match is_pk_destiny_or_origin(query) {
            Ok(value) => value,
            Err(value) => return value,
        };
        let pk_info = (pk_origin, pk_destiny);
        let frame = execute_pk_query(
            query,
            reps,
            id,
            &values,
            Self::execute_delete,
            pk_info,
            node_info,
        )?;
        Ok(frame)
    }

    fn handle_update(
        query: String,
        rep_nodes: Arc<Mutex<HashMap<String, Vec<String>>>>,
        table_type: i32,
        id: &String,
        nodes: &Arc<Mutex<usize>>,
        nodes_i: &Arc<Mutex<Vec<String>>>,
    ) -> Result<Frame, Error> {
        let node_info = (nodes, nodes_i);
        let condition = extract_where_clause(&query);
        let mut values = extract_values_from_condition(&condition);
        if table_type == 1 || table_type == 0 {
            Self::look_for_register(&query, &mut values, &rep_nodes, table_type, id, node_info)?;
        }

        let (pk_origin, pk_destiny) = match is_pk_destiny_or_origin(&query) {
            Ok(value) => value,
            Err(value) => return value,
        };
        let pk_info = (pk_origin, pk_destiny);
        let frame = execute_pk_query(
            &query,
            &rep_nodes,
            id,
            &values,
            Self::execute_update,
            pk_info,
            node_info,
        )?;
        Ok(frame)
    }

    fn handle_insert(
        query: &str,
        rep_nodes: &Arc<Mutex<HashMap<String, Vec<String>>>>,
        id: &str,
        nodes: &Arc<Mutex<usize>>,
        nodes_i: &Arc<Mutex<Vec<String>>>,
    ) -> Result<Frame, Error> {
        let table_types = match Self::validate_insert(query)? {
            Ok(data) => data,
            Err(error_frame) => return Ok(error_frame),
        };
        Self::execute_insert_process(query, rep_nodes, id, table_types, nodes, nodes_i)
    }

    fn validate_insert(query: &str) -> Result<Result<Vec<i32>, Frame>, Error> {
        if !query.contains("VALUES") {
            return Ok(Err(handle_error(&ErrorCql::InvalidSyntax.to_string())));
        }
        let (pk_origin, pk_destiny) = match is_pk_destiny_or_origin(query) {
            Ok(value) => value,
            Err(value) => return Err(value.unwrap_err()),
        };
        let table_types = match (pk_origin, pk_destiny) {
            (true, false) => vec![0],   // Solo origen
            (false, true) => vec![1],   // Solo destino
            (false, false) => vec![2],  // Ni origen ni destino
            (true, true) => vec![0, 1], // Ambos
        };
        let t_name = match extract_table_name(query) {
            Some(table) => table,
            None => return Ok(Err(handle_error(&ErrorCql::InvalidTable.to_string()))),
        };
        let value = extract_value_from_query(query, "flight_number").unwrap_or_default();
        if value.is_empty() {
            return Ok(Ok(table_types));
        }
        let base_file = "../files/estadoVuelos.txt";
        let file_path = create_or_load_file(&t_name, base_file)?;
        match check_if_flight_exist(&file_path, &value, &t_name) {
            Ok(_) => Ok(Ok(table_types)),
            Err(e) => {
                if e.to_string().contains("ExistingFlight") {
                    Ok(Err(handle_error(&ErrorCql::ExistingFlight.to_string())))
                } else {
                    Ok(Err(handle_error(&e.to_string())))
                }
            }
        }
    }

    fn execute_insert_process(
        query: &str,
        rep_nodes: &Arc<Mutex<HashMap<String, Vec<String>>>>,
        id: &str,
        table_types: Vec<i32>,
        nodes: &Arc<Mutex<usize>>,
        nodes_i: &Arc<Mutex<Vec<String>>>,
    ) -> Result<Frame, Error> {
        let node_info = (nodes, nodes_i);
        let mut frame = Frame::new(OpCode::Error, b"Error executing insert".to_vec());
        for table_type in table_types {
            if let Ok(Some(new_frame)) =
                Self::execute_insert(query, rep_nodes, &id.to_string(), table_type, node_info)
            {
                frame = new_frame;
            }
        }
        if frame.opcode == OpCode::Error {
            return Ok(frame);
        }
        match write_files_for_insert(query) {
            Ok(_) => Ok(frame),
            Err(e) => Ok(handle_error(&e.to_string())),
        }
    }

    fn exe_delete_query(
        permissions: &Permissions,
        query: &str,
        id: &String,
        rep_nodes: &Arc<Mutex<HashMap<String, Vec<String>>>>,
        table_type: i32,
        values: Vec<String>,
        node_info: NodeInfo,
    ) -> Result<Frame, Error> {
        let (nodes, nodes_i) = node_info;
        if let Some(error_frame) = permissions.error_permissions_are_not_write() {
            return error_frame;
        }
        if let Some(value) = Self::handle_clear_db(query, id, rep_nodes, nodes, nodes_i) {
            return value;
        }
        let mut result = String::new();
        let frame = Self::handle_delete(
            query,
            rep_nodes,
            table_type,
            id,
            &values,
            &mut result,
            node_info,
        )?;
        if frame.opcode == OpCode::Error {
            return Ok(frame);
        }
        Self::delete_both_tables(query, rep_nodes, id, result, &values, nodes, nodes_i)?;
        Ok(frame)
    }

    fn process_insert_query(
        permissions: &Permissions,
        query: &str,
        rep_nodes: &Arc<Mutex<HashMap<String, Vec<String>>>>,
        id: &str,
        nodes: &Arc<Mutex<usize>>,
        nodes_i: &Arc<Mutex<Vec<String>>>,
    ) -> Result<Frame, Error> {
        if let Some(error_frame) = permissions.error_permissions_are_not_write() {
            return error_frame;
        }
        let frame = Self::handle_insert(query, rep_nodes, id, nodes, nodes_i)?;
        if frame.opcode == OpCode::Error {
            return Ok(frame);
        }
        if query.contains("seguimientoVuelos") {
            Self::insert_both_table(query, "estadoVuelos", rep_nodes, id, nodes, nodes_i)?;
        } else if query.contains("estadoVuelos") {
            Self::insert_both_table(query, "seguimientoVuelos", rep_nodes, id, nodes, nodes_i)?;
        }
        Ok(frame)
    }

    // ********************************************************************************************************************************************************************

    // ******************************************* DESCUBRIMIENTO Y MANEJO DE MENSAJES NODE **********************************************************************************

    fn discover_nodes(
        neighbors: &Arc<Mutex<Vec<String>>>,
        gossip_digest: &Arc<Mutex<HashMap<String, GossipDigest>>>,
        id: &String,
        node_connections: &Arc<Mutex<HashMap<String, Vec<String>>>>,
    ) -> io::Result<()> {
        // Obtener una copia de los neighbors sin mantener el lock
        let neighbors_copy = {
            let guard = neighbors.lock().map_err(|e| {
                io::Error::new(io::ErrorKind::Other, format!("Lock error: {:?}", e))
            })?;
            guard.clone()
        };

        // Obtener una copia de las conexiones sin mantener el lock
        let connections_copy = {
            let guard = node_connections.lock().map_err(|e| {
                io::Error::new(io::ErrorKind::Other, format!("Lock error: {:?}", e))
            })?;
            guard.clone()
        };

        println!("Node {} neighbors: {:?}", id, neighbors_copy);
        Self::connect_neighbors(neighbors_copy, id, gossip_digest, connections_copy)?;
        Ok(())
    }

    fn attempt_connection(
        node_id: &str,
        gossip_digest: &Arc<Mutex<HashMap<String, GossipDigest>>>,
    ) -> io::Result<()> {
        let direction_node = BASE_IP_ADDRESS.to_owned() + node_id;
        let address = format!("{}:{}", direction_node, BASE_PORT);
        match TcpStream::connect(address) {
            Ok(stream) => {
                stream.set_read_timeout(Some(Duration::from_secs(1)))?;
                stream.set_write_timeout(Some(Duration::from_secs(1)))?;
                if let Ok(mut gossip_map) = gossip_digest.lock() {
                    if let Some(digest) = gossip_map.get_mut(node_id) {
                        digest.state = true;
                    }
                }
                Ok(())
            }
            Err(e) => {
                if node_id != "1" {
                    if let Ok(mut gossip_map) = gossip_digest.lock() {
                        if let Some(digest) = gossip_map.get_mut(node_id) {
                            digest.state = false;
                        }
                    }
                }
                Err(e)
            }
        }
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
        Self::actualize_state(gossip_digest_map, neighbor_set, id)?;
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

    fn actualize_state(
        gossip_digest_map: MutexGuard<'_, HashMap<String, GossipDigest>>,
        neighbor_set: HashSet<String>,
        id: &str,
    ) -> io::Result<()> {
        for (node_id, gossip_digest) in gossip_digest_map.iter() {
            if neighbor_set.contains(node_id) || node_id == id {
                let digest = if gossip_digest.state { "ALIVE" } else { "DEAD" };
                println!(
                    "Node {}: State: {}, Heartbeat: {}, Last updated: {:.2?} ago",
                    node_id,
                    digest,
                    gossip_digest.heartbeat_state.version,
                    gossip_digest.last_updated.elapsed()
                );
            }
        }
        Ok(())
    }

    fn connect_neighbors(
        neighbors: Vec<String>,
        id: &str,
        gossip_digest: &Arc<Mutex<HashMap<String, GossipDigest>>>,
        mut node_connections: HashMap<String, Vec<String>>,
    ) -> Result<(), Error> {
        for node_id in neighbors.iter() {
            if node_id == id {
                if let Ok(mut gossip_map) = gossip_digest.lock() {
                    if let Some(digest) = gossip_map.get_mut(node_id) {
                        digest.state = true;
                    }
                }
                continue;
            }
            if Self::attempt_connection(node_id, gossip_digest).is_ok() {
                let mut updated = false;
                if let Ok(mut gossip_digest_guard) = gossip_digest.lock() {
                    if let Some(entry) = gossip_digest_guard.get_mut(node_id) {
                        entry.last_updated = Instant::now();
                        updated = true;
                    }
                }
                if updated {
                    // Actualizar las conexiones localmente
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
        Ok(())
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
                format!("{}/0/QUERY_ERROR/Connection closed", id)
            }
            Ok(size) => {
                let encrypted_data = &buffer[..size];
                let mut decrypted_message = decrypt_message(encrypted_data);
                // para un resultado que se arma de a partes en distintos se toma solo el primer header
                if index != 0 {
                    decrypted_message = decrypted_message
                        .lines()
                        .skip(1)
                        .collect::<Vec<&str>>()
                        .join("\n");
                    decrypted_message
                } else {
                    decrypted_message
                }
            }
            Err(e) => {
                eprintln!("Failed to read response from Node {}: {}", id, e);
                format!("{}/0/QUERY_ERROR/Failed to read response", id)
            }
        }
    }

    fn handle_message_type(
        message_info: (&str, Vec<&str>, &str),
        ids: (String, &String),
        shared_resources: (&mut TcpStream, i32),
        gossip_data: (GossipGuard<'_>, &GossipArc),
        neighbors: &Arc<Mutex<Vec<String>>>,
        node_connections: &Arc<Mutex<HashMap<String, Vec<String>>>>,
        node_info: NodeInfo,
    ) -> Result<(), Error> {
        let (message_type, parts, message) = message_info;
        let (node_id, id) = ids;
        let (stream, table_type) = shared_resources;
        let (nodes, nodes_i) = node_info;
        let (mut gossip_digest_guard, gossip_digest) = gossip_data;

        match message_type {
            "REPLICATE" => {
                handle_replicate(parts, &node_id, id, stream, table_type, nodes, nodes_i)?;
            }
            "SYN" => {
                handle_syn(id, &mut gossip_digest_guard, parts, stream, gossip_digest)?;
            }
            "ACK" => {
                handle_ack_message(gossip_digest, message)?;
            }
            "ACK2" => {
                process_gossip(&mut gossip_digest_guard, parts[3], true);
            }
            "QUERY" => {
                handle_query(parts, &node_id, id, stream, table_type, nodes, nodes_i)?;
            }
            "NEW_NODE" => {
                Self::handle_new_node(id, &node_id, neighbors, node_connections)?;
            }
            "DEAD_NODE" => {
                Self::handle_down_node(&node_id, nodes_i, gossip_digest_guard);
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

    fn update_config_nodes(new_node_id: &str) -> io::Result<()> {
        let mut file = OpenOptions::new()
            .write(true)
            .truncate(true)
            .create(true)
            .open("config.txt")?;

        writeln!(file, "nodes={}", new_node_id)?;
        Ok(())
    }

    pub fn extract_and_clear_key(
        log_queries: &Arc<Mutex<HashMap<String, String>>>,
        id_to_recover: &str,
    ) -> String {
        if let Ok(mut map) = log_queries.lock() {
            if let Some(existing_value) = map.get_mut(id_to_recover) {
                let extracted_value = existing_value.clone();
                existing_value.clear();
                return extracted_value;
            }
        }
        String::new()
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

    fn write_to_log(event_type: &str, node_id: &str, details: &str) -> io::Result<()> {
        if (event_type == "NODE_DOWN" || event_type == "NODE_UP")
            && !Self::check_last_state(node_id, event_type)?
        {
            return Ok(());
        }

        let timestamp = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap()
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

    // *******************************************************************************************************************************************************************************

    //********************************************* READ REAPAIR *********************************************************************************************************************

    fn handle_read_repair(
        primary_data: &str,
        rep_nodes: &Arc<Mutex<HashMap<String, Vec<String>>>>,
        id: usize,
        query: &str,
        t_type: i32,
        nodes: &Arc<Mutex<usize>>,
        nodes_i: &Arc<Mutex<Vec<String>>>,
    ) -> io::Result<()> {
        println!("REPLICADORES PARA REPAIR: {:?}", rep_nodes);
        println!("ID CON EL QUE SE PIDE EL REP:  {}", id);
        let rep_ids = match get_replicator_ids(rep_nodes, id)? {
            Some(ids) => ids,
            None => return Ok(()),
        };

        let (headers, mut records) = parse_header_and_data(primary_data)?;
        if headers.is_empty() {
            return Ok(());
        }
        let table_name = match extract_table_name(query) {
            Some(name) => name,
            None => {
                println!("Error al extraer tabla");
                return Ok(());
            }
        };
        let node_info = (id, nodes, nodes_i);
        Self::process_records(
            &rep_ids,
            query,
            (table_name.as_str(), t_type),
            &mut records,
            rep_nodes.clone(),
            headers,
            node_info,
        )
    }

    fn process_records(
        rep_ids: &[String],
        query: &str,
        table_data: (&str, i32),
        p_rec: &mut HashMap<String, Record>,
        data: Arc<Mutex<HashMap<String, Vec<String>>>>,
        hdrs: Vec<&str>,
        node_info: (usize, &Arc<Mutex<usize>>, &Arc<Mutex<Vec<String>>>),
    ) -> Result<(), Error> {
        let (table_name, table_type) = table_data;
        let table_info = (hdrs, table_name);
        let (node_id, nodes, node_i) = node_info;
        let consistency = get_consistency_level(table_name);
        match consistency {
            ConsistencyLevel::Strong => {
                Self::repair_replicator(
                    (rep_ids, node_id),
                    query,
                    table_type,
                    p_rec,
                    &data,
                    table_info,
                    nodes,
                    node_i,
                )?;
            }
            ConsistencyLevel::Weak => {
                //como es weak se repara eventualmente
            }
        }
        Ok(())
    }

    fn repair_replicator(
        node_info: (&[String], usize),
        query: &str,
        table_type: i32,
        p_rec: &mut HashMap<String, Record>,
        data: &Arc<Mutex<HashMap<String, Vec<String>>>>,
        table_info: (Vec<&str>, &str),
        nodes: &Arc<Mutex<usize>>,
        nodes_i: &Arc<Mutex<Vec<String>>>,
    ) -> Result<(), Error> {
        let (rep_ids, node_id) = node_info;
        let (headers, table_name) = table_info;
        Self::collect_records_from_replicators(rep_ids, node_id, query, table_type, p_rec)?;
        let headers_str = headers.join(",");
        let latest_records = find_latest_records_by_flight(p_rec);

        for (_, record) in latest_records {
            Self::update_record(
                record,
                (&table_name.to_string(), &headers_str),
                data,
                node_id,
                nodes,
                nodes_i,
            )?;
        }
        Ok(())
    }

    fn collect_records_from_replicators(
        rep_ids: &[String],
        node_id: usize,
        query: &str,
        table_type: i32,
        p_rec: &mut HashMap<String, Record>,
    ) -> Result<(), Error> {
        for replicator_id in rep_ids {
            let direction_node = BASE_IP_ADDRESS.to_owned() + replicator_id;
            let address = format!("{}:{}", direction_node, BASE_PORT);
            if let Ok(mut stream) = TcpStream::connect(address) {
                let message = format!("{}/{}/QUERY/{}/{}", node_id, 0, query, table_type);
                let encrypted_data = encrypt_message(&message);
                if stream.write_all(&encrypted_data).is_ok() {
                    let mut buffer = [0; 1024];
                    if let Ok(size) = stream.read(&mut buffer) {
                        if size > 0 {
                            let decrypted_data = decrypt_message(&buffer[..size]);
                            parse_records(&decrypted_data, p_rec)?;
                        }
                    }
                }
            }
        }
        Ok(())
    }

    fn update_record(
        record: &Record,
        table_data: (&String, &str),
        replicator_nodes: &Arc<Mutex<HashMap<String, Vec<String>>>>,
        node_id: usize,
        nodes: &Arc<Mutex<usize>>,
        nodes_i: &Arc<Mutex<Vec<String>>>,
    ) -> Result<(), Error> {
        let (table_name, headers) = table_data;

        let set_clause = headers
            .split(',')
            .enumerate()
            .map(|(i, header)| format!("{} = '{}'", header.trim(), record.values[i]))
            .collect::<Vec<String>>()
            .join(", ");

        let where_clause = if table_name == "estadoVuelos" {
            format!(
                "origin = '{}' AND date = '{}' AND flight_number = '{}'",
                record.values[2], // origin
                record.values[4],
                record.values[0] // date
            )
        } else {
            format!(
                "flight_number = '{}'",
                record.values[0] // flight_number
            )
        };
        let update_query = format!(
            "UPDATE {} SET {} WHERE {}",
            table_name, set_clause, where_clause
        );
        Self::send_repair(update_query, replicator_nodes, node_id, nodes, nodes_i)?;
        Ok(())
    }

    fn send_repair(
        update_query: String,
        replicator_nodes: &Arc<Mutex<HashMap<String, Vec<String>>>>,
        node_id: usize,
        nodes: &Arc<Mutex<usize>>,
        nodes_i: &Arc<Mutex<Vec<String>>>,
    ) -> Result<(), Error> {
        if update_query != "up to date" {
            let query_bytes = update_query.as_bytes();
            let query_length = (query_bytes.len() as u32).to_be_bytes();
            let mut result_body: Vec<u8> = Vec::new();
            result_body.extend_from_slice(&query_length);
            result_body.extend_from_slice(query_bytes);
            Self::handle_client_query(
                &result_body,
                replicator_nodes.clone(),
                &node_id.to_string(),
                &None,
                nodes,
                nodes_i,
                &false,
            )?;
        }
        Ok(())
    }

    fn execute_repair(
        query: &str,
        values: &[String],
        rep_nodes: &Arc<Mutex<HashMap<String, Vec<String>>>>,
        table_type: i32,
        id: &str,
        nodes: &Arc<Mutex<usize>>,
        nodes_i: &Arc<Mutex<Vec<String>>>,
    ) -> Result<Frame, Error> {
        let (frame, primary_data) =
            Self::execute_select(query, values, rep_nodes, table_type, id, nodes, nodes_i)?;
        if frame.opcode == OpCode::Error {
            return Ok(frame);
        }

        let records_by_hash = group_records_by_hash(&primary_data, values, query, nodes, nodes_i)?;
        Self::process_repair_for_hashes(
            records_by_hash,
            rep_nodes.clone(),
            query,
            table_type,
            nodes,
            nodes_i,
        )?;
        Ok(frame)
    }

    fn process_repair_for_hashes(
        records_by_hash: HashMap<usize, String>,
        rep_nodes: Arc<Mutex<HashMap<String, Vec<String>>>>,
        query: &str,
        table_type: i32,
        nodes: &Arc<Mutex<usize>>,
        nodes_i: &Arc<Mutex<Vec<String>>>,
    ) -> Result<(), Error> {
        for (id_hash, records) in records_by_hash {
            Self::handle_read_repair(
                &records, &rep_nodes, id_hash, query, table_type, nodes, nodes_i,
            )?;
        }
        Ok(())
    }

    fn delete_both_tables(
        query: &str,
        rep_nodes: &Arc<Mutex<HashMap<String, Vec<String>>>>,
        id: &String,
        result: String,
        values: &[String],
        nodes: &Arc<Mutex<usize>>,
        nodes_i: &Arc<Mutex<Vec<String>>>,
    ) -> Result<(), Error> {
        let node_info = (nodes, nodes_i);
        if query.contains("seguimientoVuelos") {
            Self::delete_from_table(
                query,
                "estadoVuelos",
                rep_nodes,
                id,
                &result,
                values,
                node_info,
            )?;
        } else if query.contains("estadoVuelos") {
            Self::delete_from_table(
                query,
                "seguimientoVuelos",
                rep_nodes,
                id,
                &result,
                values,
                node_info,
            )?;
        };
        Ok(())
    }

    fn look_both_tables(
        query: &str,
        result: &mut String,
        query_select: String,
        values: Vec<String>,
        rep_nodes: &Arc<Mutex<HashMap<String, Vec<String>>>>,
        id: &str,
        node_info: NodeInfo,
    ) -> Result<(), Error> {
        let (nodes, nodes_i) = node_info;
        if query.contains("seguimientoVuelos") {
            *result =
                Self::execute_select(&query_select, &values, rep_nodes, 2, id, nodes, nodes_i)?.1;
        } else if query.contains("estadoVuelos") {
            let table_type = if query.contains("origin") { 0 } else { 1 };
            *result = Self::execute_select(
                &query_select,
                &values,
                rep_nodes,
                table_type,
                id,
                nodes,
                nodes_i,
            )?
            .1;
        };
        Ok(())
    }

    fn handle_clear_db(
        query: &str,
        id: &String,
        rep_nodes: &Arc<Mutex<HashMap<String, Vec<String>>>>,
        nodes: &Arc<Mutex<usize>>,
        nodes_i: &Arc<Mutex<Vec<String>>>,
    ) -> Option<Result<Frame, Error>> {
        let node_info = (nodes, nodes_i);
        if !query.contains("WHERE") {
            let parts: Vec<&str> = query.split_whitespace().collect();
            if let Some(from_index) = parts.iter().position(|&x| x.eq_ignore_ascii_case("FROM")) {
                if let Some(next_word) = parts.get(from_index + 2) {
                    if !next_word.ends_with(';') && *next_word != ";" {
                        return Some(Ok(handle_error(&ErrorCql::InvalidSyntax.to_string())));
                    }
                }
            }
            return Some(Self::clear_db(id, query, rep_nodes, node_info));
        }
        None
    }

    fn handle_dead_node(
        query: &str,
        id: usize,
        replicator_nodes: &HashMap<String, Vec<String>>,
        table_type: i32,
        e: Error,
        index: usize,
    ) -> String {
        if !query.contains("SELECT") {
            log_query(id, query);
        }
        if !query.contains("INSERT") {
            manage_node_unavailable(replicator_nodes, id, query, table_type, e, index)
        } else {
            format!("{}/{}/QUERY_RESULT/{}", id, 0, "Executed on Replicators")
        }
    }
    fn match_connections(
        decrypted_message: String,
        rep_nodes: &Arc<Mutex<HashMap<String, Vec<String>>>>,
        mut stream: TcpStream,
        id: &Arc<String>,
        accounts: &Option<Arc<Vec<Account>>>,
        node_info: NodeInfo,
        digest: &Arc<Mutex<HashMap<String, GossipDigest>>>,
        sender: &Sender<(String, String)>,
        neighbors: &Arc<Mutex<Vec<String>>>,
        node_connections: &Arc<Mutex<HashMap<String, Vec<String>>>>,
    ) -> Result<(), Error> {
        let (nodes, nodes_i) = node_info;
        if decrypted_message.starts_with("FRAME|") {
            //conexion del cliente
            match string_to_frame(&decrypted_message) {
                Ok(frame) => {
                    let rep_nodes_c = Arc::clone(rep_nodes);
                    Self::handle_client_connection(
                        &mut stream,
                        rep_nodes_c,
                        frame,
                        id,
                        accounts,
                        nodes,
                        nodes_i,
                    )
                }
                Err(e) => {
                    println!("Error al convertir string a Frame: {:?}", e);
                    Err(e)
                }
            }
        } else {
            // conexión de nodo
            Self::handle_node_connection(
                &mut stream,
                digest,
                id,
                sender,
                &decrypted_message,
                neighbors,
                node_connections,
                node_info,
            )
        }
    }

    fn query_for_pk(
        guard_node_count: (MutexGuard<'_, usize>, MutexGuard<'_, Vec<String>>),
        id_info: (bool, bool, &String),
        query: &str,
        result_b: &mut Vec<u8>,
        rep: MutexGuard<'_, HashMap<String, Vec<String>>>,
        node_info: NodeInfo,
        frame: &mut Frame,
    ) -> Result<(), Error> {
        let (nodes_count, inactive_nodes) = guard_node_count;
        let (pk_origin, pk_destiny, id) = id_info;
        Ok(for node_id in 1..=*nodes_count {
            if !inactive_nodes.contains(&node_id.to_string()) {
                let table_types = match (pk_origin, pk_destiny) {
                    (true, false) => vec![0],   // Solo origen
                    (false, true) => vec![1],   // Solo destino
                    (false, false) => vec![2],  // Ni origen ni destino
                    (true, true) => vec![0, 1], // Ambos
                };
                for t_type in table_types {
                    if let Some(new_frame) = Self::manage_query_exe(
                        node_id, id, query, result_b, t_type, &rep, node_info,
                    )? {
                        *frame = new_frame;
                    }
                }
            }
        })
    }
    fn handle_new_node(
        id: &String,
        node_id: &String,
        neighbors: &Arc<Mutex<Vec<String>>>,
        node_connections: &Arc<Mutex<HashMap<String, Vec<String>>>>,
    ) -> Result<(), Error> {
        Ok(if *id == "1" {
            let new_node_id = node_id.clone();
            if let Ok(mut neighbors) = neighbors.lock() {
                if !neighbors.contains(&new_node_id) {
                    if let Err(e) = Self::update_config_nodes(&new_node_id) {
                        eprintln!("Error updating config.txt: {}", e);
                    }

                    neighbors.push(new_node_id.clone());
                    Self::write_to_log("NODE_UP", &new_node_id, "New node joined the network")?;

                    if let Ok(mut connections) = node_connections.lock() {
                        connections
                            .entry(new_node_id.clone())
                            .or_insert_with(Vec::new)
                            .push("1".to_string());

                        connections
                            .get_mut("1")
                            .map(|conns| conns.push(new_node_id));
                    }
                }
            }
        })
    }

    fn handle_down_node(
        node_id: &String,
        nodes_i: &Arc<Mutex<Vec<String>>>,
        mut gossip_digest_guard: MutexGuard<'_, HashMap<String, GossipDigest>>,
    ) {
        let dead_node_id = node_id.clone();

        if let Ok(mut inactive) = nodes_i.lock() {
            if !inactive.contains(&dead_node_id) {
                inactive.push(dead_node_id.clone());
                if let Some(digest) = gossip_digest_guard.get_mut(&dead_node_id) {
                    digest.state = false;
                }
            }
        }
    }
}

// *************************************************************************************************************************************************************************************
#[cfg(test)]
mod tests {
    use crate::node::{Node, BASE_IP_ADDRESS, BASE_PORT};
    use lib::{configuration::Configuration, protocols::gossip_digest::GossipDigest};
    use std::{
        collections::HashMap,
        io::{Error, ErrorKind::InvalidData},
        sync::{Arc, Mutex, MutexGuard},
    };

    use lib::cql::parser::parse_data;
    use lib::hash::hashing;

    fn assert_node_is_created_with_valid_id(id: usize) -> Node {
        let node_result: Result<Node, Error> = Node::new(id.to_string(), Configuration::new());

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
        let result: Result<Node, Error> = Node::new("-1".to_string(), Configuration::new());
        assert!(result.is_err());

        let error: Error = result.unwrap_err();

        assert_eq!(error.kind(), InvalidData);
        assert_eq!(error.to_string(), "Node id is not valid");
    }

    #[test]
    fn assert_node_with_existing_id_is_not_created() {
        let node: Result<Node, Error> = Node::new("7".to_string(), Configuration::new());

        let duplicated_node: Result<Node, Error> = Node::new("7".to_string(), Configuration::new());

        assert!(node.is_ok());
        assert!(duplicated_node.is_err());
    }

    #[test]
    fn test_hashing() {
        let value = "test_key".to_string();
        let result = hashing(
            &value,
            &Arc::new(Mutex::new(8)),
            &Arc::new(Mutex::new(Vec::new())),
        );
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
