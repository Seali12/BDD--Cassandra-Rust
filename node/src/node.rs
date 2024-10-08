/*
Correr el programa: cargo run --bin nodo-id

*/

const BASE_PORT: usize = 8000;
static BASE_IP_ADDRESS: &str = "127.0.0.1";

use std::{
    borrow::Cow,
    collections::HashMap,
    io::{self, Error, ErrorKind::InvalidData, Read, Write},
    net::{SocketAddr, TcpListener, TcpStream},
    sync::{
        mpsc::{channel, Receiver, Sender},
        Arc, Mutex, MutexGuard,
    },
    thread,
    time::{Duration, Instant},
};

use rand::{rngs::ThreadRng, seq::SliceRandom, thread_rng, Rng};

use crate::{gossip_digest::GossipDigest, heartbeat_state::HeartBeatState};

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
    message_receiver: Arc<Mutex<Receiver<(String, String)>>>,
    pub data: Arc<Mutex<Vec<String>>>,
    gossip_digest: Arc<Mutex<HashMap<String, GossipDigest>>>,
    is_seed_node: bool,
    neighbors: Arc<Mutex<Vec<String>>>,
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

    

        let generation: usize = 0;
        let version: usize = 0;

        node_information_for_gossip.insert(id.clone(), GossipDigest::new(ip_address.clone()));

        let (message_sender, receiver) = channel();

        // armo la data con la ip, gen y ver
        let data: Vec<String> = vec![format!("{}:{}:{}", ip_address, generation, version)];

        let mut initial_neighbors = Vec::new();
        let is_seed_node: bool = id == "1";
        
        if is_seed_node{
            for i in 1..=8 {
                initial_neighbors.push(i.to_string());
            }
        }else{
            initial_neighbors.push("1".to_string()); // seed
            initial_neighbors.push(id.clone()); // el mismo
            let mut rng = rand::thread_rng();
            while initial_neighbors.len() < 4 {
                let rand = rng.gen_range(2..=8).to_string();
                if !initial_neighbors.contains(&rand) {
                    initial_neighbors.push(rand);
                }
            }
        }


        Ok(Node {
            id: Arc::new(id),
            listener: Arc::new(listener),
            message_sender,
            message_receiver: Arc::new(Mutex::new(receiver)),
            data: Arc::new(data.into()),
            gossip_digest: Arc::new(Mutex::new(node_information_for_gossip)),
            is_seed_node,
            neighbors: Arc::new(Mutex::new(initial_neighbors)),
        })
    }

    

    /// Starts node, exchanges information with nodes and prints the information
    /// about the node and the other nodes that it knows about
    pub fn run(&self) -> io::Result<()> {
        self.start_listener()?;
        self.start_heartbeat_increment();
        self.start_gossip();
        self.start_discovery();
        self.start_periodic_print();
        self.start_message_processing();

        Ok(())
    }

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
                        Self::handle_connection(&mut stream, &gossip_digest, &id, &sender)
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
        let gossip_digest: Arc<Mutex<HashMap<String, GossipDigest>>> =
            Arc::clone(&self.gossip_digest);
        let id: Arc<String> = Arc::clone(&self.id);

        thread::spawn(move || loop {
            thread::sleep(Duration::from_secs(1));
            Self::send_syn_to_random_node(&gossip_digest, &id);
        });
    }

    fn start_discovery(&self) {
        let gossip_digest: Arc<Mutex<HashMap<String, GossipDigest>>> =
            Arc::clone(&self.gossip_digest);
        let id: Arc<String> = Arc::clone(&self.id);
        let is_seed_node = self.is_seed_node;
        let neighbors = self.neighbors.clone();

        thread::spawn(move || loop {
            thread::sleep(Duration::from_secs(1));
            Self::discover_nodes(&neighbors, &gossip_digest, &id, is_seed_node);
        });
    }

    fn start_periodic_print(&self) {
        let gossip_digest: Arc<Mutex<HashMap<String, GossipDigest>>> =
            Arc::clone(&self.gossip_digest);
        let id: Arc<String> = Arc::clone(&self.id);
        let is_seed_node = self.is_seed_node;

        thread::spawn(move || loop {
            thread::sleep(Duration::from_secs(1));
            Self::print_state(&gossip_digest, &id, is_seed_node);
        });
    }

    fn compare_actual_with_newer_data(mut data: MutexGuard<Vec<String>>) {
        if data.len() < 2 {
            println!("Not enough data to compare.");
            return;
        }

        let mut oldest_version_index: usize = 0;
        let parts_first_gossip_digest: Vec<&str> = data[0].split(":").collect();
        let mut oldest_version: &str = parts_first_gossip_digest[2];

        for i in 1..data.len() {
            let parts_gossip_digest: Vec<&str> = data[i].split(":").collect();
            let version: &str = parts_gossip_digest[2];

            // Si encontramos un nodo con una versión más nueva, actualizamos la referencia
            if version > oldest_version {
                oldest_version_index = i;
                oldest_version = version;
            }
        }

        // si la versión más reciente no es la primera, actualizamos la lista
        if oldest_version_index != 0 {
            println!(
                "Updating to newer version from node {}",
                oldest_version_index
            );
            data.swap(0, oldest_version_index); // Colocamos el nodo más reciente en la posición 0
            data.remove(1); // Removemos el nodo más antiguo
            println!("{:?}", data);
        } else {
            println!("All nodes have the same or older version.");
        }
    }

    fn start_message_processing(&self) {
        let message_receiver: Arc<Mutex<Receiver<(String, String)>>> =
            Arc::clone(&self.message_receiver);
        let data: Arc<Mutex<Vec<String>>> = Arc::clone(&self.data);

        thread::spawn(move || loop {
            if let Ok((_, message)) = message_receiver.lock().unwrap().try_recv() {
                let mut data: MutexGuard<Vec<String>> = data.lock().unwrap();
                data.push(message.clone());

                println!("VECTOR RECIBIDO: {:?}", data);

                Self::compare_actual_with_newer_data(data);
            } else {
                thread::sleep(Duration::from_millis(100));
            }
        });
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
                        if let Ok(response) = Self::handle_sampling_request(id, gossip_digest_guard, &node_id) {
                            stream.write_all(response.as_bytes()).unwrap();
                        }
                         },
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

                // *** HAY QUE VER COMO HACER QUE LA DATA SE COMPARTA EN EL GOSSIP DIGEST
                // DE TODOS LOS NODOS Y NO DEL ID 1 ****
                

                if should_update {
                    if to_modify {
                        gossip_digest
                            .entry(remote_id.clone())
                            .and_modify(|e| {
                                e.endpoint = remote_endpoint.clone();
                                e.heartbeat_state.generation = remote_generation;
                                e.heartbeat_state.version = remote_version;
                                e.last_updated = remote_last_updated;
                                e.load_information = remote_information.clone();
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
    ) {
        let gossip_digest_guard = gossip_digest.lock().unwrap();
        let serialized_gossip = Self::serialize_gossip_digest(&gossip_digest_guard);
        let nodes: Vec<String> = gossip_digest_guard
            .keys()
            .filter(|&node_id| node_id != id)
            .cloned()
            .collect();
        drop(gossip_digest_guard);

        if let Some(random_node) = nodes.choose(&mut rand::thread_rng()) {
            let _ = Self::send_syn_to_node(gossip_digest, id, random_node, &serialized_gossip);
        }
    }

    fn send_syn_to_node(
        gossip_digest: &Arc<Mutex<HashMap<String, GossipDigest>>>,
        id: &str,
        node_id: &str,
        serialized_gossip: &str,
    ) -> io::Result<()> {
        let mut stream = TcpStream::connect(format!(
            "{}:{}",
            BASE_IP_ADDRESS,
            BASE_PORT + node_id.parse::<usize>().unwrap_or(0)
        ))?;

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


      
      fn handle_sampling_request(id: &str, gossip_digest_guard:MutexGuard<'_, HashMap<String, GossipDigest>>, requester_id: &str) -> io::Result<String> {
        let mut available_nodes: Vec<String> = gossip_digest_guard.keys()
            .filter(|&node_id| node_id != requester_id && node_id != id)
            .cloned()
            .collect();
        
        available_nodes.shuffle(&mut rand::thread_rng());
        let response = available_nodes.iter().take(2).cloned().collect::<Vec<String>>().join(",");
        
        Ok(response)
    }


    fn request_nodes_from_neighbor(
        neighbor_id: &str,
        requester_id: &str,
        exclude_nodes: &[String],
    ) -> io::Result<Vec<String>> {
        let mut stream = TcpStream::connect(format!(
            "{}:{}",
            BASE_IP_ADDRESS,
            BASE_PORT + neighbor_id.parse::<usize>().unwrap_or(0)
        ))?;

        let message = format!("{},SAMPLING_REQUEST", requester_id);
        stream.write_all(message.as_bytes())?;

        let mut response = String::new();
        stream.read_to_string(&mut response)?;

        let new_nodes: Vec<String> = response
            .split(',')
            .filter(|&node_id| node_id != requester_id && !exclude_nodes.contains(&node_id.to_string()))
            .map(String::from)
            .collect();

        Ok(new_nodes)
    }



    fn perform_sampling(
        gossip_digest: &Arc<Mutex<HashMap<String, GossipDigest>>>,
        id: &str,
        is_seed_node: bool,
        mut connected_nodes: Vec<String>,
    ) -> Vec<String> {
        let mut rng = rand::thread_rng();
        let seed_node_id = "1".to_string();

        
        if !is_seed_node {
            connected_nodes.retain(|node_id| *node_id == seed_node_id || *node_id != id);
        } else {
            connected_nodes.retain(|node_id| *node_id != id);
        }

        
        if let Some(neighbor) = connected_nodes.choose(&mut rng) {
            if let Ok(new_nodes) = Self::request_nodes_from_neighbor(neighbor, id, &connected_nodes) {
                
                for new_node in new_nodes.iter().take(2) {
                    if !connected_nodes.contains(new_node) && Self::attempt_connection(new_node).is_ok() {
                        if connected_nodes.len() >= 3 {
                            connected_nodes.pop();
                        }
                        connected_nodes.push(new_node.clone());
                    }
                }
            }
        }

       
        while connected_nodes.len() < 3 {
            let random_node = (1..=8).filter(|&n| n.to_string() != *id && !connected_nodes.contains(&n.to_string()))
                                     .collect::<Vec<_>>()
                                     .choose(&mut rng)
                                     .map(|&n| n.to_string());
            
            if let Some(node_id) = random_node {
                if Self::attempt_connection(&node_id).is_ok() {
                    connected_nodes.push(node_id);
                }
            }
        }

        
        let mut gossip_digest_guard = gossip_digest.lock().unwrap();
        for node_id in &connected_nodes {
            gossip_digest_guard.entry(node_id.clone()).or_insert_with(|| {
                GossipDigest::new(format!("{}:{}", BASE_IP_ADDRESS, BASE_PORT + node_id.parse::<usize>().unwrap_or(0)))
            });
        }

        connected_nodes
    }



    fn start_sampling_process(
        gossip_digest: &Arc<Mutex<HashMap<String, GossipDigest>>>,
        id: &str,
        is_seed_node: bool,
        mut connected_nodes: Vec<String>,
    ) {
        let gossip_digest_clone = Arc::clone(gossip_digest);
        let id_clone = id.to_string();

        std::thread::spawn(move || {
            let mut last_sampling = Instant::now();

            loop {
                if last_sampling.elapsed() >= Duration::from_secs(15) {
                    connected_nodes = Self::perform_sampling(
                        &gossip_digest_clone,
                        &id_clone,
                        is_seed_node,
                        connected_nodes,
                    );
                    last_sampling = Instant::now();
                }

                // gossip?
                for node_id in &connected_nodes {
                    if let Err(e) = Self::send_syn_to_node(&gossip_digest_clone, &id_clone, node_id, &Self::serialize_gossip_digest(&gossip_digest_clone.lock().unwrap())) {
                        println!("Error sending SYN to node {}: {:?}", node_id, e);
                    }
                }

                std::thread::sleep(Duration::from_secs(1));
            }
        });
    }

    fn discover_nodes(
        neighbors:  &Arc<Mutex<Vec<String>>>,
        gossip_digest: &Arc<Mutex<HashMap<String, GossipDigest>>>,
        id: &str,
        is_seed_node: bool,
    ) {
        let mut nodes_to_discover: Vec<i32> = vec![1, 2, 3, 4, 5, 6, 7, 8];
        if !is_seed_node {
            nodes_to_discover.remove(0);
            nodes_to_discover.insert(0, 1);
        }

        let neighbors = neighbors.lock().unwrap().clone();
        
        for i in neighbors{
            let node_id = i.to_string();
            if node_id != id {
                if Self::attempt_connection(&node_id).is_ok() {
                    let mut gossip_digest_guard = gossip_digest.lock().unwrap();
                    if !gossip_digest_guard.contains_key(&node_id) {
                        gossip_digest_guard.insert(
                            node_id.clone(),
                            GossipDigest::new(format!(
                                "{}:{}",
                                BASE_IP_ADDRESS,
                                BASE_PORT + node_id.parse::<usize>().unwrap_or(0)
                            )),
                        );
                    }
                }
            }
        }
    }



    fn discover_nodes_sampling(
        gossip_digest: &Arc<Mutex<HashMap<String, GossipDigest>>>,
        id: &str,
        is_seed_node: bool,
    ) {
        let mut rng = rand::thread_rng();
        let mut connected_nodes = Vec::new();
        let seed_node_id = "1".to_string();

        //conectarse al nodo semilla si no es el nodo semilla, siempre?
        if !is_seed_node {
            connected_nodes.push(seed_node_id.clone());
        }

        // Conectarse inicialmente a otros dos nodos aleatorios, era aleatorio?
        while connected_nodes.len() < 3 {
            let random_node = (1..=8).filter(|&n| n.to_string() != *id && n.to_string() != seed_node_id)
                                     .collect::<Vec<_>>()
                                     .choose(&mut rng)
                                     .map(|&n| n.to_string());
            
            if let Some(node_id) = random_node {
                if !connected_nodes.contains(&node_id) && Self::attempt_connection(&node_id).is_ok() {
                    connected_nodes.push(node_id.clone());
                    let mut gossip_digest_guard = gossip_digest.lock().unwrap();
                    gossip_digest_guard.entry(node_id.clone()).or_insert_with(|| {
                        GossipDigest::new(format!("{}:{}", BASE_IP_ADDRESS, BASE_PORT + node_id.parse::<usize>().unwrap_or(0)))
                    });
                }
            }
        }

        // Iniciar el proceso de sampling
        Self::start_sampling_process(gossip_digest, id, is_seed_node, connected_nodes);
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
    ) {
        println!("Node {}- Seed: {is_seed_node} - Current cluster state:", id);
        let gossip_digest_map: MutexGuard<'_, HashMap<String, GossipDigest>> =
            gossip_digest.lock().unwrap();

        for (node_id, gossip_digest) in gossip_digest_map.iter() {
            let digest: &str = if node_id == id
                || gossip_digest.last_updated.elapsed() < Duration::from_secs(20)
            {
                "ALIVE"
            } else {
                "DEAD"
            };
            
            println!(
                "   Node {}: State: {}, Heartbeat: {}, Last updated: {:.2?} ago",
                node_id,
                digest,
                gossip_digest.heartbeat_state.version,
                gossip_digest.last_updated.elapsed()
            );
        }
        println!("\n");
    }

    pub fn manage_gossip(&self) -> io::Result<()> {
        loop {
            let mut input: String = String::new();
            std::io::stdin().read_line(&mut input)?;
            let input: &str = input.trim();

            if input.to_lowercase() == "exit" {
                break;
            } else if input.to_lowercase().starts_with("gossip ") {
                self.send_message_between_nodes();
            } else if input.to_lowercase().starts_with("send ") {
                let parts: Vec<&str> = input.splitn(2, ' ').collect();
                let db = parts[1];
                // Intentamos obtener el lock del HashMap
                if let Ok(mut digest_guard) = self.gossip_digest.lock() {
                    // Buscamos la entrada que necesitamos modificar
                    if let Some(gossip_digest) = digest_guard.get_mut("1") {
                        // Modificamos el campo `load_information`
                        gossip_digest.load_information = db.to_string();
                    } else {
                        println!("No se encontró la clave '1' en el gossip digest.");
                    }
                } else {
                    println!("Error al intentar bloquear el gossip digest.");
                }
            } else {
                println!("Command not found. Use 'gossip <mensaje>' to send a message or 'exit' to finish the program.");
            }

            

            println!("{:?}", self.data);
        }

        Ok(())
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

    fn send_message_between_nodes(&self) {
        let mut range: ThreadRng = thread_rng();
        let mut id_receiver_node: String = range.gen_range(1..=3).to_string();

        while id_receiver_node == self.id.to_string() {
            id_receiver_node = range.gen_range(1..=3).to_string();
        }

        let gossip_digest_map: MutexGuard<'_, HashMap<String, GossipDigest>> =
            self.gossip_digest.lock().unwrap();
        let gossip_digest: &GossipDigest = gossip_digest_map.get(&self.id.to_string()).unwrap();
        let message: String = format!(
            "{}:{}:{}",
            gossip_digest.endpoint,
            gossip_digest.heartbeat_state.generation,
            gossip_digest.heartbeat_state.version
        );
        let version = gossip_digest.heartbeat_state.version;
        // version
        println!("Version is: {}", version);

        self.data
            .lock()
            .expect("Failed to lock the mutex")
            .push(message.to_string());

        Node::send_custom_message(message, &self.id, &id_receiver_node);
    }

}

#[cfg(test)]
mod tests {
    use crate::{
        gossip_digest::GossipDigest,
        heartbeat_state::HeartBeatState,
        node::{Node, BASE_PORT},
    };
    use std::{
        collections::HashMap,
        io::{Error, ErrorKind::InvalidData},
        sync::MutexGuard,
    };

    #[test]
    fn assert_node_seed_created_successfully() {
        let node: Result<Node, Error> = Node::new("1".to_string());
        assert!(node.is_ok());

        let node: Node = node.unwrap();
        assert_eq!(*node.id, "1".to_string());

        let mutex_guard_data: MutexGuard<'_, Vec<String>> = node.data.lock().unwrap();
        assert!(mutex_guard_data[0].contains(
            format!(
                "127.0.0.1:{}:0:0",
                BASE_PORT + node.id.parse::<usize>().unwrap()
            )
            .as_str()
        ));

        assert_eq!(node.is_seed_node, true);

        let mutex_guard_gossip_digest: MutexGuard<'_, HashMap<String, GossipDigest>> =
            node.gossip_digest.lock().unwrap();
        assert!(mutex_guard_gossip_digest.contains_key("1"));
        assert_eq!(mutex_guard_gossip_digest["1"].endpoint, "127.0.0.1");
        assert_eq!(
            mutex_guard_gossip_digest["1"].heartbeat_state,
            HeartBeatState::new()
        )
    }

    #[test]
    fn assert_node_not_seed_created_successfully() {
        let node: Result<Node, Error> = Node::new("3".to_string());
        assert!(node.is_ok());

        let node: Node = node.unwrap();
        assert_eq!(*node.id, "3".to_string());

        let mutex_guard_data: MutexGuard<'_, Vec<String>> = node.data.lock().unwrap();
        assert!(mutex_guard_data[0].contains(
            format!(
                "127.0.0.1:{}:0:0",
                BASE_PORT + node.id.parse::<usize>().unwrap()
            )
            .as_str()
        ));

        assert_eq!(node.is_seed_node, false);

        let mutex_guard_gossip_digest: MutexGuard<'_, HashMap<String, GossipDigest>> =
            node.gossip_digest.lock().unwrap();
        assert!(mutex_guard_gossip_digest.contains_key("3"));
        assert_eq!(mutex_guard_gossip_digest["3"].endpoint, "127.0.0.1");
        assert_eq!(
            mutex_guard_gossip_digest["3"].heartbeat_state,
            HeartBeatState::new()
        )
    }

    #[test]
    fn assert_node_with_invalid_id_is_not_created() {
        let result: Result<Node, Error> = Node::new("-1".to_string());
        assert!(result.is_err());

        let error: Error = result.unwrap_err();
        assert_eq!(error.kind(), InvalidData);
        assert_eq!(error.to_string(), "Node id is not valid");
    }
}
