/*
Correr el programa: cargo run --bin nodo-id

Tareas pendientes:
-Crear un nodo (✔)
-Añadir y quitar nodos (✔)
-Añadir estados nodos basicos (✔)
-Crear un cluster (✗)
-Desconectar un nodo y ver que los demás nodos puedan seguir comunicandose entre sí,
y que se den cuenta de la desconexión de ese nodo. (✔)
-Lograr que la comunicación sea aleatoria. (✔)
-Dar mas probabilidad de comunicación con nodos semilla (Que conocen la topología del cluster) (✗)
-Lograr que la comunicación no contemple si ya se intercambió información con un nodo. (?)
-Crear heartbeat state para nodos (✔)
-Crear application state para nodos (✗)
-Crear endpoint state para nodos (✗)
-Implementar SYN (✗)
-Implementar primer ACK (✗)
-Implementar segundo ACK (✗)
-Tests (✗)
*/

const BASE_PORT: usize = 8000;
static BASE_IP_ADDRESS: &str = "127.0.0.1";

use std::{
    borrow::Cow,
    collections::HashMap,
    io::{self, Read, Write},
    net::{SocketAddr, TcpListener, TcpStream},
    sync::{
        mpsc::{channel, Receiver, Sender},
        Arc, Mutex, MutexGuard,
    },
    thread,
    time::{Duration, Instant},
};

use rand::{rngs::ThreadRng, thread_rng, Rng};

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
    pub db: Arc<Mutex<Vec<String>>>,
    gossip_digest: Arc<Mutex<HashMap<String, GossipDigest>>>,
}

fn take_ip_address_from_socket(listener: &TcpListener) -> io::Result<String> {
    let socket_address: SocketAddr = listener.local_addr()?;
    let string_socket_address: String = socket_address.to_string();
    let vector_socket_address: Vec<&str> = string_socket_address.split(':').collect();

    Ok(vector_socket_address[0].to_string())
}

impl Node {
    /// Creates new node from id. id must be positive and should not be the same as
    /// other node's ide.
    pub fn new(id: String) -> Result<Self, io::Error> {
        let port: usize = BASE_PORT + id.parse::<usize>().unwrap_or(0);

        let listener: TcpListener = TcpListener::bind(format!("{}:{}", BASE_IP_ADDRESS, port))?;

        let mut node_information_for_gossip: HashMap<String, GossipDigest> = HashMap::new();
        let ip_address: String = take_ip_address_from_socket(&listener)?;

        let generation: usize = 0; // generacion, deberia arrancar en 0?
        let version: usize = 0; // entiendo que la version arranca en 0?

        node_information_for_gossip.insert(id.clone(), GossipDigest::new(ip_address.clone()));

        let (message_sender, receiver) = channel();

        // armo la data con la ip, gen y ver
        let data: Vec<String> = vec![format!(
            "{}:{}:{}",
            ip_address, generation, version
        )];

        let db: Vec<String> = Vec::new();

        Ok(Node {
            id: Arc::new(id),
            listener: Arc::new(listener),
            message_sender,
            message_receiver: Arc::new(Mutex::new(receiver)),
            data: Arc::new(data.into()),
            db: Arc::new(db.into()),
            gossip_digest: Arc::new(Mutex::new(node_information_for_gossip)),
        })
    }

    /// Starts node, exchanges information with nodes and prints the information
    /// about the node and the other nodes that it knows about
    pub fn run(&self) -> io::Result<()> {
        self.start_listener()?;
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
        let socket_address: Arc<String> = Arc::new(take_ip_address_from_socket(&self.listener)?);

        thread::spawn(move || {
            for stream in listener.incoming() {
                let gossip_digest: Arc<Mutex<HashMap<String, GossipDigest>>> =
                    Arc::clone(&gossip_digest);
                let id: Arc<String> = Arc::clone(&id);
                let sender: Sender<(String, String)> = sender.clone();
                let socket_address: Arc<String> = Arc::clone(&socket_address);

                thread::spawn(move || {
                    if let Ok(mut stream) = stream {
                        Self::handle_connection(
                            &socket_address,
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

    fn start_gossip(&self) {
        let gossip_digest: Arc<Mutex<HashMap<String, GossipDigest>>> =
            Arc::clone(&self.gossip_digest);
        let id: Arc<String> = Arc::clone(&self.id);

        thread::spawn(move || loop {
            thread::sleep(Duration::from_secs(1));
            Self::send_gossip(&gossip_digest, &id);
        });
    }

    fn start_discovery(&self) {
        let gossip_digest: Arc<Mutex<HashMap<String, GossipDigest>>> =
            Arc::clone(&self.gossip_digest);
        let id: Arc<String> = Arc::clone(&self.id);

        thread::spawn(move || loop {
            thread::sleep(Duration::from_secs(1));
            Self::discover_nodes(&gossip_digest, &id);
        });
    }

    fn start_periodic_print(&self) {
        let gossip_digest: Arc<Mutex<HashMap<String, GossipDigest>>> =
            Arc::clone(&self.gossip_digest);
        let id: Arc<String> = Arc::clone(&self.id);

        thread::spawn(move || loop {
            thread::sleep(Duration::from_secs(3));
            Self::print_state(&gossip_digest, &id);
        });
    }

    fn compare_actual_with_newer_data(mut data: MutexGuard<Vec<String>>) {
        if data.len() < 2 {
            println!("Not enough data to compare.");
            return;
        }

        let mut oldest_version_index = 0;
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

        thread::spawn(move || {
            loop {
                if let Ok((_, message)) = message_receiver.lock().unwrap().try_recv() {
                    let mut data: MutexGuard<Vec<String>> = data.lock().unwrap();
                    data.push(message.clone());
                    // logica adicional para procesar el mensaje
                    println!("Data Recibida: {:?}", data);

                    Self::compare_actual_with_newer_data(data);
                } else {
                    thread::sleep(Duration::from_millis(100));
                }
            }
        });
    }

    fn handle_gossip_message(
        gossip_digest: &mut MutexGuard<'_, HashMap<String, GossipDigest>>,
        node_id: &str,
        version: usize,
        socket_address: &Arc<String>,
        id: &str,
        stream: &mut TcpStream,
    ) {
        gossip_digest
            .entry(node_id.to_owned())
            .and_modify(|e| {
                e.heartbeat_state.version = version;
                e.last_updated = Instant::now();
            })
            .or_insert(GossipDigest {
                endpoint: socket_address.to_string(),
                heartbeat_state: HeartBeatState {
                    generation: 0,
                    version,
                },
                last_updated: Instant::now(),
            });

        let response: String =
            (*format!("{},{},ACK", id, gossip_digest[id].heartbeat_state.version)).to_string();
        stream.write_all(response.as_bytes()).unwrap();
    }

    fn handle_connection(
        socket_address: &Arc<String>,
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
                if parts.len() >= 3 {
                    let node_id: String = parts[0].to_string();
                    let version: usize = parts[1].parse::<usize>().unwrap_or(0);
                    let message_type: &str = parts[2];

                    let mut gossip_digest: MutexGuard<'_, HashMap<String, GossipDigest>> =
                        gossip_digest.lock().unwrap();
                    match message_type {
                        "GOSSIP" => {
                            Self::handle_gossip_message(
                                &mut gossip_digest,
                                &node_id,
                                version,
                                socket_address,
                                id,
                                stream,
                            );
                        }
                        /*  Revisar mensaje ACK
                        "ACK" => {
                            state.entry(node_id.clone()).and_modify(|e| {
                                if heartbeat > e.heartbeat {
                                    e.heartbeat = heartbeat;
                                    e.last_updated = Instant::now();
                                }

                            });
                        },
                        */
                        "CUSTOM" => {
                            if parts.len() >= 4 {
                                let custom_message: String = parts[3..].join(",");
                                sender.send((node_id.clone(), custom_message)).unwrap();
                            }
                            let response: String =
                                format!("{},{},ACK", id, gossip_digest[id].heartbeat_state.version);
                            stream.write_all(response.as_bytes()).unwrap();
                        }

                        _ => {}
                    }
                }
            }
        }
    }

    fn send_gossip(gossip_digest: &Arc<Mutex<HashMap<String, GossipDigest>>>, id: &str) {
        let mut gossip_digest: MutexGuard<'_, HashMap<String, GossipDigest>> =
            gossip_digest.lock().unwrap();

        // aumentamos la version para saber hace cuanto esta vivo
        if let Some(gossip_digest) = gossip_digest.get_mut(id) {
            gossip_digest.heartbeat_state.version += 1;
            gossip_digest.last_updated = Instant::now();
        };

        let version: usize = gossip_digest[id].heartbeat_state.version;

        for (node_id, gossip_digest) in gossip_digest.iter_mut() {
            if node_id != id {
                if let Ok(mut stream) = TcpStream::connect(format!(
                    "{}:{}",
                    BASE_IP_ADDRESS,
                    BASE_PORT + node_id.parse::<usize>().unwrap_or(0)
                )) {
                    let message: String = format!("{},{},GOSSIP", id, version);
                    if stream.write_all(message.as_bytes()).is_ok() {
                        let mut response: [u8; 1024] = [0; 1024];
                        if stream.read(&mut response).is_ok() {
                            let response_str: Cow<'_, str> = String::from_utf8_lossy(&response);
                            let parts: Vec<&str> = response_str.split(',').collect();
                            if parts.len() == 3 && parts[2] == "ACK" {
                                let remote_version: usize = parts[1].parse::<usize>().unwrap_or(0);
                                if remote_version > gossip_digest.heartbeat_state.version {
                                    gossip_digest.heartbeat_state.version = remote_version;
                                    gossip_digest.last_updated = Instant::now();
                                }
                            }
                        }
                    }
                }
            }
        }
    }

    fn discover_nodes(gossip_digest: &Arc<Mutex<HashMap<String, GossipDigest>>>, id: &str) {
        for i in 1..8 {
            // Intentamos descubrir nodos del 1 al 8
            let node_id: String = i.to_string();
            if node_id != id {
                if let Ok(mut stream) =
                    TcpStream::connect(format!("{}:{}", BASE_IP_ADDRESS, BASE_PORT + i))
                {
                    let local_version: usize =
                        gossip_digest.lock().unwrap()[id].heartbeat_state.version;
                    let message: String = format!("{},{},GOSSIP", id, local_version);

                    if stream.write_all(message.as_bytes()).is_ok() {
                        let mut response: [u8; 1024] = [0; 1024];

                        if stream.read(&mut response).is_ok() {
                            // let response_str = String::from_utf8_lossy(&response);
                            // let parts: Vec<&str> = response_str.split(',').collect();
                            // TODAVIA NO MANEJAMOS ACK
                            // if parts.len() == 3 && parts[2] == "ACK" {
                            //     let remote_heartbeat = parts[1].parse::<u64>().unwrap_or(0);
                            //     let mut state = state.lock().unwrap();
                            //     state.entry(node_id.clone()).and_modify(|e| {
                            //         if remote_heartbeat > e.heartbeat {
                            //             e.heartbeat = remote_heartbeat;
                            //             e.last_updated = Instant::now();
                            //         }
                            //     }).or_insert(NodeState {
                            //         heartbeat: remote_heartbeat,
                            //         last_updated: Instant::now(),
                            //     });
                            // }
                        }
                    }
                }
            }
        }
    }

    fn print_state(gossip_digest: &Arc<Mutex<HashMap<String, GossipDigest>>>, id: &str) {
        println!("Node {} - Current cluster state:", id);
        let gossip_digest_map: MutexGuard<'_, HashMap<String, GossipDigest>> =
            gossip_digest.lock().unwrap();
        for (node_id, gossip_digest) in gossip_digest_map.iter() {
            let digest: &str = if node_id == id
                || gossip_digest.last_updated.elapsed() < Duration::from_secs(15)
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
                self.db.lock().unwrap().push(db.to_string());
                self.send_data_between_nodes(&db.to_string());
            
            }else {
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
            // Arreglarlo sacando el message duplicado (Si lo sacas ahora rompe)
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
            gossip_digest.heartbeat_state.version,
            
        );
    
        self.data
            .lock()
            .expect("Failed to lock the mutex")
            .push(message.to_string());

        Node::send_custom_message(message, &self.id, &id_receiver_node);
    }


    fn send_data_between_nodes(&self, data: &String) {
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
            data,
            gossip_digest.heartbeat_state.generation,
            gossip_digest.heartbeat_state.version,
            
        );
    
        self.data
            .lock()
            .expect("Failed to lock the mutex")
            .push(message.to_string());

        Node::send_custom_message(message, &self.id, &id_receiver_node);
    }
}
