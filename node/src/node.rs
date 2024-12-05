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
        create_node_csv_files, create_node_directories, execute_node_query_recovery,
        execute_pk_query, extract_value_from_query, find_latest_records_by_flight,
        generate_rand_neighbors, get_replicator_ids, group_records_by_hash, handle_log,
        handle_query, handle_query_locally, initialize_replicators, initilize_node_information,
        is_pk_destiny_or_origin, parse_client_query, replace_neighbors, values_to_hash,
        write_files_for_insert,
    },
};
use rand::Rng;

use std::net::SocketAddr;
use std::ops::ControlFlow;
use std::path::PathBuf;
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
    pub configuration: Configuration,
    pub accounts: Option<Arc<Vec<Account>>>,
    log_queries: Arc<Mutex<HashMap<String, String>>>,
}

fn ask_for_recovery(node: &Node) {
    let address = format!("{}:{}", BASE_IP_ADDRESS, BASE_PORT + 1);
    let socket_addr: SocketAddr = match address.parse() {
        Ok(addr) => addr,
        Err(e) => {
            eprintln!(
                "Failed to parse address {}: {}. Using default address.",
                address, e
            );
            "127.0.0.1:8080".parse().unwrap()
        }
    };
    let stream = TcpStream::connect_timeout(&socket_addr, Duration::from_secs(1));
    match stream {
        Ok(mut stream) => {
            let message = format!("{}/{}/RECOVERY/{}", 1, node.id, 0);
            let encrypted_data: Vec<u8> = encrypt_message(&message);
            if let Err(e) = stream.write_all(&encrypted_data) {
                eprintln!("Failed to send query to Node {}: {}", 1, e);
            }
        }
        Err(e) => eprintln!("Failed to send to {}: {}", address, e),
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
            let mut initial_neighbors = Vec::new();
            let id_seed_node: usize = configuration.get::<usize>("id_seed_node").unwrap_or(1);
            let is_seed_node: bool = id == id_seed_node.to_string();

            let mut node_connections = HashMap::new();
            let nodes: usize = configuration.get::<usize>("nodes").unwrap_or(8);

            for i in 1..=nodes {
                node_connections.insert(i.to_string(), Vec::new());
            }
            let neighbors: usize = configuration.get::<usize>("neighbors").unwrap_or(4);

            let mut log = HashMap::new();
            if is_seed_node {
                for id in 1..=nodes {
                    log.insert(id.to_string(), String::new());
                }
            }

            Self::initialize_neighbors(
                is_seed_node,
                &mut initial_neighbors,
                &id,
                &mut node_connections,
                nodes,
                neighbors,
                id_seed_node,
            )?;
            let mut initialization_file = String::new();
            let replicators = initialize_replicators(&nodes);
            if is_seed_node {
                if let Err(e) = create_node_directories(nodes) {
                    return Err(Error::new(
                        InvalidData,
                        format!("Failed to create node directories: {}", e),
                    ));
                }

                if let Err(e) = create_node_csv_files(nodes, &replicators) {
                    return Err(Error::new(
                        InvalidData,
                        format!("Failed to create CSV files: {}", e),
                    ));
                }
                initialization_file = configuration
                    .get::<String>("initialization_file")
                    .unwrap_or("initial_data.txt".to_string());
            }
            let node = Node {
                id: Arc::new(id.clone()),
                listener: Arc::new(listener),
                message_sender,
                gossip_digest: Arc::new(Mutex::new(node_information_for_gossip)),
                is_seed_node,
                neighbors: Arc::new(Mutex::new(initial_neighbors)),
                node_connections: Arc::new(Mutex::new(node_connections)),
                replicator_nodes: Arc::new(Mutex::new(replicators)),
                configuration: configuration.clone(),
                accounts: None,
                log_queries: Arc::new(Mutex::new(log)),
            };
            if is_seed_node {
                node.initialize_with_file_data(&id, initialization_file, &nodes)?;
            }
            if !is_seed_node {
                ask_for_recovery(&node);
            }

            Ok(node)
        }

        pub fn process_log_data(data: &str, node_id: &String, nodes: &usize) -> io::Result<()> {
            let mut r_lines = Vec::new();
            for line in data.split('\n') {
                if line.trim().is_empty() {
                    continue;
                }
                let parts: Vec<&str> = line.split('|').collect();
                match parts.len() {
                    2 => {
                        let (repair_id, query) = (parts[0], parts[1]);
                        if let ControlFlow::Break(_) = Self::recovery_query_node(
                            repair_id,
                            node_id,
                            query,
                            &mut r_lines,
                            &line.to_string(),
                            nodes,
                        ) {
                            continue;
                        }
                    }
                    3 => {
                        let (repair_id, query, rep_id) = (parts[0], parts[1], parts[2]);
                        if let ControlFlow::Break(_) = Self::recovery_query_rep(
                            rep_id,
                            node_id,
                            query,
                            &mut r_lines,
                            &line.to_string(),
                            repair_id,
                            nodes,
                        ) {
                            continue;
                        }
                    }
                    _ => {
                        r_lines.push(line.to_string());
                        continue;
                    }
                }
            }

            Ok(())
        }

        fn manage_initial_frame(
            initial_frame: Frame,
            stream: &mut TcpStream,
            replicator_nodes: &Arc<Mutex<HashMap<String, Vec<String>>>>,
            id: &String,
            accounts: &Option<Arc<Vec<Account>>>,
            nodes: &usize,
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
            };
            Ok(())
        }

        fn manage_encrypted_farme(
            decrypted_message: String,
            replicator_nodes: &Arc<Mutex<HashMap<String, Vec<String>>>>,
            id: &String,
            stream: &mut TcpStream,
            accounts: &Option<Arc<Vec<Account>>>,
            nodes: &usize,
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

        fn initialize_with_file_data(
            &self,
            id: &String,
            initialization_file: String,
            nodes: &usize,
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
            self.start_sampling()?;
            self.start_connection_handler()
        }

        fn start_connection_handler(&self) -> io::Result<()> {
            let listener = Arc::clone(&self.listener);
            let id = Arc::clone(&self.id);
            let gossip_digest = Arc::clone(&self.gossip_digest);
            let sender = self.message_sender.clone();
            let replicator_nodes = Arc::clone(&self.replicator_nodes);
            let accounts: Option<Arc<Vec<Account>>> = self.accounts.as_ref().map(Arc::clone);
            let configuration: &Configuration = &self.configuration;
            let nodes: usize = configuration.get::<usize>("nodes").unwrap_or(8);
            let log_queries = Arc::clone(&self.log_queries);

            thread::spawn(move || {
                for stream in listener.incoming() {
                    match stream {
                        Ok(stream) => {
                            let id = Arc::clone(&id);
                            let digest = Arc::clone(&gossip_digest);
                            let sender = sender.clone();
                            let rep_nodes = Arc::clone(&replicator_nodes);
                            let accounts: Option<Arc<Vec<Account>>> =
                                accounts.as_ref().map(Arc::clone);
                            let log = Arc::clone(&log_queries);

                            thread::spawn(move || {
                                let node_info = (&id, &nodes);
                                if Self::handle_connection(
                                    stream, &digest, &sender, &rep_nodes, &accounts, &log,
                                    node_info,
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
                let _ =
                    send_syn_to_random_nodes(&gossip_digest, &id, &neighbors, &replication_factor);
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

        fn start_sampling(&self) -> io::Result<()> {
            let neighbors = Arc::clone(&self.neighbors);
            let id = Arc::clone(&self.id);
            let node_connections = Arc::clone(&self.node_connections);
            let is_seed_node = self.is_seed_node;
            let configuration: &Configuration = &self.configuration;
            let nodes: usize = configuration.get::<usize>("nodes").unwrap_or(8);
            let id_seed_node: usize = configuration.get::<usize>("id_seed_node").unwrap_or(1);
            thread::spawn(move || -> io::Result<()> {
                let mut rng = rand::thread_rng();
                loop {
                    thread::sleep(Duration::from_secs(10));
                    if is_seed_node {
                        continue; // el nodo semilla (1) no actualiza sus vecinos, tiene a todos
                    }
                    let n_guard = neighbors.lock().map_err(|e| {
                        io::Error::new(io::ErrorKind::Other, format!("Lock error: {:?}", e))
                    })?;
                    let gard = node_connections.lock().map_err(|e| {
                        io::Error::new(io::ErrorKind::Other, format!("Lock error: {:?}", e))
                    })?;
                    let current_neighbors: HashSet<String> = n_guard.iter().cloned().collect(); // los vecinos hasta el momento
                    let new_neigh =
                        generate_rand_neighbors(&mut rng, &id, current_neighbors, &nodes); // dos vecinos nuevos random
                    let replace: Vec<String> = n_guard // elijo que vecinos switchear
                        .iter()
                        .filter(|&n| *n != *id && *n != id_seed_node.to_string())
                        .cloned()
                        .collect();
                    replace_neighbors(replace, new_neigh, n_guard, gard, &id);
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
            log_queries: &Arc<Mutex<HashMap<String, String>>>,
            node_info: (&Arc<String>, &usize),
        ) -> io::Result<()> {
            let mut buffer = [0; 1024];
            let (id, nodes) = node_info;
            let size = stream.read(&mut buffer)?;
            if size == 0 {
                return Ok(());
            }
            let encrypted_data = &buffer[..size];
            let decrypted_message = decrypt_message(encrypted_data);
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
                    log_queries,
                    nodes,
                )
            }
        }

        fn handle_client_connection(
            stream: &mut TcpStream,
            rep_nodes: Arc<Mutex<HashMap<String, Vec<String>>>>,
            frame: Frame,
            id: &String,
            accounts: &Option<Arc<Vec<Account>>>,
            nodes: &usize,
        ) -> io::Result<()> {
            Self::manage_initial_frame(frame, stream, &rep_nodes, id, accounts, nodes)?;
            loop {
                let mut buffer = [0; 1024];
                match stream.read(&mut buffer) {
                    Ok(0) => {
                        return Ok(());
                    }
                    Ok(size) => {
                        let decrypted = decrypt_message(&buffer[..size]);
                        Self::manage_encrypted_farme(
                            decrypted, &rep_nodes, id, stream, accounts, nodes,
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
            log_queries: &Arc<Mutex<HashMap<String, String>>>,
            nodes: &usize,
        ) -> io::Result<()> {
            Self::process_node_message(
                stream,
                gossip_digest,
                id,
                sender,
                initial_message,
                log_queries,
                nodes,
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
                    log_queries,
                    nodes,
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
            rep_nodes: Arc<Mutex<HashMap<String, Vec<String>>>>,
            id: &String,
            accounts: &Option<Arc<Vec<Account>>>,
            nodes: &usize,
        ) -> io::Result<Frame> {
            let (query, table_type, permissions) = match parse_client_query(body, accounts.clone())
            {
                Ok(value) => value,
                Err(value) => return value,
            };
            let condition: String = extract_where_clause(&query);
            let values = extract_values_from_condition(&condition);

            if query.contains("SELECT") {
                if let Some(error_frame) = permissions.error_permissions_are_none() {
                    return error_frame;
                }
                Self::execute_repair(&query, &values, &rep_nodes, table_type, id, nodes)?;
                let (result, _) =
                    Self::execute_select(&query, &values, &rep_nodes, table_type, id, nodes)?;
                Ok(result)
            } else if query.contains("INSERT") {
                Self::process_insert_query(&permissions, &query, &rep_nodes, id, nodes)
            } else if query.contains("CREATE TABLE") {
                if let Some(error_frame) = permissions.error_permissions_are_not_write() {
                    return error_frame;
                }
                Ok(Self::execute_create(&query, id, nodes))
            } else if query.contains("DELETE") {
                Self::process_delete_query(
                    &permissions,
                    &query,
                    id,
                    &rep_nodes,
                    table_type,
                    values,
                    nodes,
                )
            } else if query.contains("UPDATE") {
                if let Some(error_frame) = permissions.error_permissions_are_not_write() {
                    return error_frame;
                }
                Ok(Self::handle_update(
                    query, rep_nodes, table_type, id, nodes,
                )?)
            } else {
                Ok(handle_error(&ErrorCql::InvalidSyntax.to_string()))
            }
        }

        fn insert_both_table(
            query: &str,
            table_name: &str,
            rep_nodes: &Arc<Mutex<HashMap<String, Vec<String>>>>,
            id: &str,
            nodes: &usize,
        ) -> io::Result<()> {
            let columns = vec!["flight_number", "origin", "destiny", "date"];
            let values = parse_values_from_insert(query, &columns);

            if values.len() < 4 {
                return Ok(());
            }
            if !values.is_empty() {
                let sync_query = Self::generate_both_query(table_name, &values);
                if !sync_query.is_empty() {
                    Self::handle_insert(&sync_query, rep_nodes, id, nodes)?;
                }
            }
            Ok(())
        }

        fn generate_both_query(table_name: &str, values: &[String]) -> String {
            if values.len() < 4 {
                return String::new();
            }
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
                 VALUES ('{}', 100, 800, '0.0:0.0', '{}', '{}', '{}')",
                 values[0],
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
            nodes: &usize,
        ) -> io::Result<()> {
            if query.contains("seguimientoVuelos") {
                Self::handle_seguimiento_delete(
                    result,
                    target_table,
                    rep_nodes,
                    id,
                    values,
                    nodes,
                )?;
            } else if query.contains("estadoVuelos") {
                Self::handle_estado_delete(target_table, rep_nodes, id, result, values, nodes)?;
            }

            Ok(())
        }

        fn handle_seguimiento_delete(
            result: &str,
            target_table: &str,
            rep_nodes: &Arc<Mutex<HashMap<String, Vec<String>>>>,
            id: &String,
            values: &[String],
            nodes: &usize,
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
                        nodes,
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
            nodes: &usize,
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
                        nodes,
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
            table_type: i32,
            id: &str,
            nodes: &usize,
        ) -> io::Result<(Frame, String)> {
            let mut total_register_str = String::new();
            let mut result_body = Vec::new();
            let mut combined_values = Vec::new();
            values_to_hash(values, query, &mut combined_values);
            check_value_to_hash(&mut combined_values);

            let mut processed_ids = HashSet::new();
            for (index, value) in combined_values.into_iter().enumerate() {
                let id_with_data = hashing(value, nodes);
                if !processed_ids.insert(id_with_data) {
                    continue; //si no esta id lo inserta en el hash para ver si esta repetido
                }
                let replicators = replicator_nodes
                    .lock()
                    .map_err(
                        |e: std::sync::PoisonError<
                            MutexGuard<'_, HashMap<String, Vec<String>>>,
                        >| {
                            io::Error::new(io::ErrorKind::Other, format!("Lock error: {:?}", e))
                        },
                    )?
                    .clone();
                let mut register = if id_with_data.to_string() == id {
                    handle_query_locally(
                        query,
                        &mut result_body,
                        table_type,
                        &id.to_string(),
                        index,
                        nodes,
                    )
                    .1
                } else {
                    Self::send_query_to_node(id_with_data, query, &replicators, index, table_type)
                };
                register.push('\n');
                total_register_str = total_register_str + &register;
            }
            result_body = Vec::new(); // limpiamos el result para el registro total
            result_body.extend_from_slice(&(2i32).to_be_bytes());
            let frame_response = Self::handle_response(&total_register_str, &mut result_body);
            Ok((frame_response, total_register_str))
        }

        fn execute_create(query: &str, id: &String, nodes: &usize) -> Frame {
            let mut result_body = Vec::new();
            let mut modified_query = String::new();
            result_body.extend_from_slice(&(6i32).to_be_bytes());
            choose_table_type(query, &mut modified_query, id);
            let mut query_parts = prepare_query_for_parser(&modified_query);

            match parser(&mut query_parts) {
                Ok(parsed_query) => match execute_query(parsed_query, nodes) {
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
            nodes: &usize,
        ) -> io::Result<Option<Frame>> {
            let mut r_body = Vec::new();
            let frame = match extract_values_insert(query, t_type) {
                Ok(value) => {
                    let id_hash = hashing(value, nodes);
                    let rep = replicator_nodes
                        .lock()
                        .map_err(|e| {
                            io::Error::new(io::ErrorKind::Other, format!("Lock error: {:?}", e))
                        })?
                        .clone();
                    r_body.extend_from_slice(&(5i32).to_be_bytes());
                    Self::manage_query_exe(id_hash, id, query, &mut r_body, t_type, &rep, nodes)?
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
            nodes: &usize,
        ) -> io::Result<Option<Frame>> {
            Self::execute_changes(
                query,
                replicator_nodes,
                id,
                values,
                table_type,
                b"Error executing delete",
                nodes,
            )
        }

        fn execute_update(
            query: &str,
            replicator_nodes: &Arc<Mutex<HashMap<String, Vec<String>>>>,
            id: &String,
            values: &[String],
            table_type: i32,
            nodes: &usize,
        ) -> io::Result<Option<Frame>> {
            Self::execute_changes(
                query,
                replicator_nodes,
                id,
                values,
                table_type,
                b"Error executing update",
                nodes,
            )
        }

        fn execute_changes(
            query: &str,
            replicator_nodes: &Arc<Mutex<HashMap<String, Vec<String>>>>,
            id: &String,
            values: &[String],
            t_type: i32,
            error_msg: &[u8],
            nodes: &usize,
        ) -> io::Result<Option<Frame>> {
            let mut r_body = Vec::new();
            let mut combined_values = Vec::new();
            let mut processed_nodes = HashSet::new();
            values_to_hash(values, query, &mut combined_values);
            check_value_to_hash(&mut combined_values);

            let mut frame = Frame::new(OpCode::Error, error_msg.to_vec());
            for value in combined_values {
                let id_hash = hashing(value, nodes);
                if !processed_nodes.insert(id_hash) {
                    continue;
                }
                let rep = replicator_nodes
                    .lock()
                    .map_err(|e| {
                        io::Error::new(io::ErrorKind::Other, format!("Lock error: {:?}", e))
                    })?
                    .clone();
                r_body.extend_from_slice(&(5i32).to_be_bytes());
                frame =
                    Self::manage_query_exe(id_hash, id, query, &mut r_body, t_type, &rep, nodes)?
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
            nodes: &usize,
        ) -> io::Result<Option<Frame>> {
            if &id_with_data.to_string() == id {
                let frame = handle_query_locally(query, result_b, t_type, id, 0, nodes).0; // caso de que se debe insertar el nodo en el mismo id que el hash genera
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
            let address = format!("{}:{}", BASE_IP_ADDRESS, BASE_PORT + id);
            let buffer = [0; 1024];
            let socket_addr = match address.parse() {
                Ok(addr) => addr,
                Err(e) => {
                    eprintln!("Failed to parse address {}: {}", address, e);
                    return format!("{}/0/QUERY_ERROR/Failed to parse address", id);
                }
            };
            let stream = TcpStream::connect_timeout(&socket_addr, Duration::from_millis(100));
            match stream {
                Ok(mut stream) => {
                    stream
                        .set_write_timeout(Some(Duration::from_millis(100)))
                        .ok();
                    stream
                        .set_read_timeout(Some(Duration::from_millis(100)))
                        .ok();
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
            log_queries: &Arc<Mutex<HashMap<String, String>>>,
            nodes: &usize,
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
                    log_queries,
                    nodes,
                )?;
            }
            Ok(())
        }

        fn clear_db(
            id: &String,
            query: &str,
            replicator_nodes: &Arc<Mutex<HashMap<String, Vec<String>>>>,
            nodes: usize,
        ) -> io::Result<Frame> {
            let result_b = &mut Vec::new();
            result_b.extend_from_slice(&(5i32).to_be_bytes());
            let mut frame = Frame::new(OpCode::Result, result_b.to_vec());
            let rep = replicator_nodes
                .lock()
                .map_err(|e| io::Error::new(io::ErrorKind::Other, format!("Lock error: {:?}", e)))?
                .clone();

            let (pk_origin, pk_destiny) = match is_pk_destiny_or_origin(query) {
                Ok(value) => value,
                Err(value) => return value,
            };

            for node_id in 1..=nodes {
                let table_types = match (pk_origin, pk_destiny) {
                    (true, false) => vec![0],   // Solo origen
                    (false, true) => vec![1],   // Solo destino
                    (false, false) => vec![2],  // Ni origen ni destino
                    (true, true) => vec![0, 1], // Ambos
                };
                for t_type in table_types {
                    if let Some(new_frame) =
                        Self::manage_query_exe(node_id, id, query, result_b, t_type, &rep, &nodes)?
                    {
                        frame = new_frame;
                    }
                }
            }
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
            nodes: &usize,
        ) -> Result<(), Error> {
            let query_select = query_to_select(query);

            let select_result_frame = Self::execute_select(
                &query_select,
                &*values,
                replicator_nodes,
                table_type,
                id,
                nodes,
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
            rep_nodes: &Arc<Mutex<HashMap<String, Vec<String>>>>,
            table_type: i32,
            id: &String,
            values: &[String],
            result: &mut String,
            nodes: &usize,
        ) -> Result<Frame, Error> {
            let query_select = query_to_select(query);
            Self::look_both_tables(
                query,
                result,
                query_select,
                values.to_vec(),
                rep_nodes,
                id,
                nodes,
            )?;

            let condition = extract_where_clause(query);
            let mut values = extract_values_from_condition(&condition);
            if table_type == 1 || table_type == 0 {
                Self::look_for_register(query, &mut values, rep_nodes, table_type, id, nodes)?;
            }
            let (pk_origin, pk_destiny) = match is_pk_destiny_or_origin(query) {
                Ok(value) => value,
                Err(value) => return value,
            };
            let pk_info = (pk_origin, pk_destiny);
            let frame = execute_pk_query(
                query,
                rep_nodes,
                id,
                &values,
                Self::execute_delete,
                nodes,
                pk_info,
            )?;
            Ok(frame)
        }

        fn handle_update(
            query: String,
            rep_nodes: Arc<Mutex<HashMap<String, Vec<String>>>>,
            table_type: i32,
            id: &String,
            nodes: &usize,
        ) -> Result<Frame, Error> {
            let condition = extract_where_clause(&query);
            let mut values = extract_values_from_condition(&condition);
            if table_type == 1 || table_type == 0 {
                Self::look_for_register(&query, &mut values, &rep_nodes, table_type, id, nodes)?;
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
                nodes,
                pk_info,
            )?;
            Ok(frame)
        }

        fn handle_insert(
            query: &str,
            rep_nodes: &Arc<Mutex<HashMap<String, Vec<String>>>>,
            id: &str,
            nodes: &usize,
        ) -> Result<Frame, Error> {
            let table_types = match Self::validate_insert(query)? {
                Ok(data) => data,
                Err(error_frame) => return Ok(error_frame),
            };
            Self::execute_insert_process(query, rep_nodes, id, table_types, nodes)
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
            nodes: &usize,
        ) -> Result<Frame, Error> {
            let mut frame = Frame::new(OpCode::Error, b"Error executing insert".to_vec());
            for table_type in table_types {
                if let Ok(Some(new_frame)) =
                    Self::execute_insert(query, rep_nodes, &id.to_string(), table_type, nodes)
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

        fn process_delete_query(
            permissions: &Permissions,
            query: &str,
            id: &String,
            rep_nodes: &Arc<Mutex<HashMap<String, Vec<String>>>>,
            table_type: i32,
            values: Vec<String>,
            nodes: &usize,
        ) -> Result<Frame, Error> {
            if let Some(error_frame) = permissions.error_permissions_are_not_write() {
                return error_frame;
            }
            if let Some(value) = Self::handle_clear_db(query, id, rep_nodes, *nodes) {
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
                nodes,
            )?;
            if frame.opcode == OpCode::Error {
                return Ok(frame);
            }
            Self::delete_both_tables(query, rep_nodes, id, result, &values, nodes)?;
            Ok(frame)
        }

        fn process_insert_query(
            permissions: &Permissions,
            query: &str,
            rep_nodes: &Arc<Mutex<HashMap<String, Vec<String>>>>,
            id: &str,
            nodes: &usize,
        ) -> Result<Frame, Error> {
            if let Some(error_frame) = permissions.error_permissions_are_not_write() {
                return error_frame;
            }
            let frame = Self::handle_insert(query, rep_nodes, id, nodes)?;
            if frame.opcode == OpCode::Error {
                return Ok(frame);
            }
            if query.contains("seguimientoVuelos") {
                Self::insert_both_table(query, "estadoVuelos", rep_nodes, id, nodes)?;
            } else if query.contains("estadoVuelos") {
                Self::insert_both_table(query, "seguimientoVuelos", rep_nodes, id, nodes)?;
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
            let neighbors = neighbors
                .lock()
                .map_err(|e| io::Error::new(io::ErrorKind::Other, format!("Lock error: {:?}", e)))?
                .clone();
            let node_connections = node_connections.lock().map_err(|e| {
                io::Error::new(io::ErrorKind::Other, format!("Lock error: {:?}", e))
            })?;
            println!("Node {} neighbors: {:?}", id, neighbors);
            Self::connect_neighbors(neighbors, id, gossip_digest, node_connections)?;
            Ok(())
        }

        fn attempt_connection(
            node_id: &str,
            gossip_digest: &Arc<Mutex<HashMap<String, GossipDigest>>>,
        ) -> io::Result<()> {
            let address = format!(
                "{}:{}",
                BASE_IP_ADDRESS,
                BASE_PORT + node_id.parse::<usize>().unwrap_or(0)
            );
            match TcpStream::connect_timeout(
                &address.parse().map_err(|e| {
                    io::Error::new(io::ErrorKind::Other, format!("Error parsing: {:?}", e))
                })?,
                Duration::from_micros(1),
            ) {
                Ok(stream) => {
                    stream.set_read_timeout(Some(Duration::from_micros(1)))?;
                    stream.set_write_timeout(Some(Duration::from_micros(1)))?;
                    if let Ok(mut gossip_map) = gossip_digest.lock() {
                        if let Some(digest) = gossip_map.get_mut(node_id) {
                            digest.state = true;
                        }
                    }
                    Ok(())
                }
                Err(e) => {
                    if let Ok(mut gossip_map) = gossip_digest.lock() {
                        if let Some(digest) = gossip_map.get_mut(node_id) {
                            digest.state = false;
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
            let gossip_digest_map = gossip_digest.lock().map_err(|e| {
                io::Error::new(io::ErrorKind::Other, format!("Lock error: {:?}", e))
            })?;
            let neighbors = neighbors.lock().map_err(|e| {
                io::Error::new(io::ErrorKind::Other, format!("Lock error: {:?}", e))
            })?;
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
            mut node_connections: MutexGuard<'_, HashMap<String, Vec<String>>>,
        ) -> Result<(), Error> {
            for node_id in neighbors.iter() {
                if Self::attempt_connection(node_id, gossip_digest).is_ok() && node_id != id {
                    let mut gossip_digest_guard = gossip_digest.lock().map_err(|e| {
                        io::Error::new(io::ErrorKind::Other, format!("Lock error: {:?}", e))
                    })?;

                    let entry = gossip_digest_guard
                        .entry(node_id.clone())
                        .or_insert_with(|| {
                            GossipDigest::new(format!(
                                "{}:{}",
                                BASE_IP_ADDRESS,
                                BASE_PORT + node_id.parse::<usize>().unwrap_or(0)
                            ))
                        });
                    entry.last_updated = Instant::now();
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
            log_queries: &Arc<Mutex<HashMap<String, String>>>,
            nodes: &usize,
        ) -> Result<(), Error> {
            let (message_type, parts, message) = message_info;
            let (node_id, id) = ids;
            let (stream, table_type) = shared_resources;
            let (mut gossip_digest_guard, gossip_digest) = gossip_data;

            match message_type {
                "REPLICATE" => {
                    handle_replicate(parts, &node_id, id, stream, table_type, nodes)?;
                }
                "SYN" => {
                    handle_syn(id, &mut gossip_digest_guard, parts, stream, gossip_digest)?;
                }
                "ACK" => {
                    let _ = handle_ack_message(gossip_digest, message);
                }
                "ACK2" => {
                    process_gossip(&mut gossip_digest_guard, parts[3], true);
                }
                "QUERY" => {
                    handle_query(parts, &node_id, id, stream, table_type, nodes)?;
                }
                "LOG" => {
                    handle_log(&parts, log_queries);
                }
                "RECOVERY" => {
                    Self::handle_recovery(parts, log_queries, nodes)?;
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

        pub fn extract_and_clear_key(
            log_queries: &Arc<Mutex<HashMap<String, String>>>,
            id_to_recover: &str,
        ) -> String {
            // Bloquea el HashMap para obtener acceso mutable
            if let Ok(mut map) = log_queries.lock() {
                // Extrae el valor correspondiente a la clave
                if let Some(existing_value) = map.get_mut(id_to_recover) {
                    let extracted_value = existing_value.clone(); // Clonar para devolver el valor actual
                    existing_value.clear(); // Limpiar el valor en el HashMap
                    return extracted_value; // Retornar el valor extraído
                }
            }
            // Si no se encuentra la clave o ocurre un error, devolver un string vacío
            String::new()
        }

        // *******************************************************************************************************************************************************************************

        //********************************************* READ REAPAIR *********************************************************************************************************************

        fn handle_read_repair(
            primary_data: &str,
            rep_nodes: &Arc<Mutex<HashMap<String, Vec<String>>>>,
            id: usize,
            query: &str,
            t_type: i32,
            nodes: &usize,
        ) -> io::Result<()> {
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
            let node_info = (id, nodes);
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
            node_info: (usize, &usize),
        ) -> Result<(), Error> {
            let (table_name, table_type) = table_data;
            let table_info = (hdrs, table_name);
            let (node_id, nodes) = node_info;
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
            nodes: &usize,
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
                if let Ok(mut stream) = TcpStream::connect(format!(
                    "{}:{}",
                    BASE_IP_ADDRESS,
                    BASE_PORT + replicator_id.parse::<usize>().unwrap_or(0)
                )) {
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
            nodes: &usize,
        ) -> Result<(), Error> {
            let (table_name, headers) = table_data;

            let set_clause = headers
                .split(',') // Dividimos el str por comas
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
            Self::send_repair(update_query, replicator_nodes, node_id, nodes)?;
            Ok(())
        }

        fn send_repair(
            update_query: String,
            replicator_nodes: &Arc<Mutex<HashMap<String, Vec<String>>>>,
            node_id: usize,
            nodes: &usize,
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
            nodes: &usize,
        ) -> Result<Frame, Error> {
            let (frame, primary_data) =
                Self::execute_select(query, values, rep_nodes, table_type, id, nodes)?;
            if frame.opcode == OpCode::Error {
                return Ok(frame);
            }

            let records_by_hash = group_records_by_hash(&primary_data, values, query, nodes)?;
            Self::process_repair_for_hashes(
                records_by_hash,
                rep_nodes.clone(),
                query,
                table_type,
                nodes,
            )?;
            Ok(frame)
        }

        fn process_repair_for_hashes(
            records_by_hash: HashMap<usize, String>,
            rep_nodes: Arc<Mutex<HashMap<String, Vec<String>>>>,
            query: &str,
            table_type: i32,
            nodes: &usize,
        ) -> Result<(), Error> {
            for (id_hash, records) in records_by_hash {
                Self::handle_read_repair(&records, &rep_nodes, id_hash, query, table_type, nodes)?;
            }
            Ok(())
        }

        fn delete_both_tables(
            query: &str,
            rep_nodes: &Arc<Mutex<HashMap<String, Vec<String>>>>,
            id: &String,
            result: String,
            values: &[String],
            nodes: &usize,
        ) -> Result<(), Error> {
            if query.contains("seguimientoVuelos") {
                Self::delete_from_table(
                    query,
                    "estadoVuelos",
                    rep_nodes,
                    id,
                    &result,
                    values,
                    nodes,
                )?;
            } else if query.contains("estadoVuelos") {
                Self::delete_from_table(
                    query,
                    "seguimientoVuelos",
                    rep_nodes,
                    id,
                    &result,
                    values,
                    nodes,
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
            nodes: &usize,
        ) -> Result<(), Error> {
            if query.contains("seguimientoVuelos") {
                *result = Self::execute_select(&query_select, &values, rep_nodes, 2, id, nodes)?.1;
            } else if query.contains("estadoVuelos") {
                let table_type = if query.contains("origin") { 0 } else { 1 };
                *result =
                    Self::execute_select(&query_select, &values, rep_nodes, table_type, id, nodes)?
                        .1;
            };
            Ok(())
        }

        fn handle_clear_db(
            query: &str,
            id: &String,
            rep_nodes: &Arc<Mutex<HashMap<String, Vec<String>>>>,
            nodes: usize,
        ) -> Option<Result<Frame, Error>> {
            if !query.contains("WHERE") {
                let parts: Vec<&str> = query.split_whitespace().collect();
                if let Some(from_index) = parts.iter().position(|&x| x.eq_ignore_ascii_case("FROM"))
                {
                    if let Some(next_word) = parts.get(from_index + 2) {
                        if !next_word.ends_with(';') && *next_word != ";" {
                            return Some(Ok(handle_error(&ErrorCql::InvalidSyntax.to_string())));
                        }
                    }
                }
                return Some(Self::clear_db(id, query, rep_nodes, nodes));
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

        fn recovery_query_node(
            repair_id: &str,
            node_id: &String,
            query: &str,
            remaining_lines: &mut Vec<String>,
            line: &String,
            nodes: &usize,
        ) -> ControlFlow<()> {
            if repair_id == node_id {
                let (pk_origin, pk_destiny) = match is_pk_destiny_or_origin(query) {
                    Ok(value) => value,
                    Err(_) => {
                        remaining_lines.push(line.to_string());
                        return ControlFlow::Break(());
                    }
                };

                let table_types = match (pk_origin, pk_destiny) {
                    (true, false) => vec![0],
                    (false, true) => vec![1],
                    (false, false) => vec![2],
                    (true, true) => vec![0, 1],
                };
                let mut flag = true;
                for table_type in table_types {
                    if query.contains("INSERT") {
                        let value = extract_values_insert(query, table_type).unwrap_or_default();
                        let id_hash = hashing(value, nodes);
                        flag = id_hash.to_string() == repair_id;
                    }
                    if flag
                        && execute_node_query_recovery(query, node_id, node_id, table_type, nodes)
                            .is_err()
                    {
                        remaining_lines.push(line.clone());
                        break;
                    }
                }
            } else {
                remaining_lines.push(line.to_string());
            }
            ControlFlow::Continue(())
        }
        fn recovery_query_rep(
            rep_id: &str,
            node_id: &String,
            query: &str,
            r_lines: &mut Vec<String>,
            line: &String,
            p_id: &str,
            nodes: &usize,
        ) -> ControlFlow<()> {
            if rep_id == node_id {
                let (pk_origin, pk_destiny) = match is_pk_destiny_or_origin(query) {
                    Ok(value) => value,
                    Err(_) => {
                        r_lines.push(line.to_string());
                        return ControlFlow::Break(());
                    }
                };

                let table_types = match (pk_origin, pk_destiny) {
                    (true, false) => vec![0],
                    (false, true) => vec![1],
                    (false, false) => vec![2],
                    (true, true) => vec![0, 1],
                };
                let mut flag = true;
                for table_type in table_types {
                    if query.contains("INSERT") {
                        let value = extract_values_insert(query, table_type).unwrap_or_default();
                        let id_hash = hashing(value, nodes);
                        flag = id_hash.to_string() == p_id;
                    }
                    if flag
                        && execute_node_query_recovery(
                            query,
                            &p_id.to_string(),
                            &rep_id.to_string(),
                            table_type,
                            nodes,
                        )
                        .is_err()
                    {
                        r_lines.push(line.clone());
                        break;
                    }
                }
            } else {
                r_lines.push(line.to_string());
            }
            ControlFlow::Continue(())
        }

        fn handle_recovery(
            parts: Vec<&str>,
            log_queries: &Arc<Mutex<HashMap<String, String>>>,
            nodes: &usize,
        ) -> Result<(), Error> {
            let id_to_recover = parts[1];
            let query_log = Self::extract_and_clear_key(log_queries, id_to_recover);
            Self::process_log_data(&query_log, &id_to_recover.to_string(), nodes)?;
            Ok(())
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
        let result = hashing(value, &8);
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
