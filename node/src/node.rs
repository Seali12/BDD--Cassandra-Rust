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
-Lograr que la comunicación no contemple si ya se intercambió información con un nodo. (✗)
-Crear heartbeat state para nodos (✗)
-Crear application state para nodos (✗)
-Crear endpoint state para nodos (✗)
-Implementar SYN (✗)
-Implementar primer ACK (✗)
-Implementar segundo ACK (✗)
-Tests (✗)
*/


use std::{
    collections::HashMap,
    io::{Read, Write, self},
    net::{TcpListener, TcpStream},
    sync::{
        mpsc::{channel, Receiver, Sender},
        Arc, Mutex,
    },
    thread,
    time::{Duration, Instant},
};

use rand::{rngs::ThreadRng, thread_rng, Rng};

use crate::{gossip_digest::GossipDigest, heart_beat_state::HeartBeatState};

#[derive(Debug)]
pub struct NodeState {
    heartbeat: u64,
    last_updated: Instant,
}

#[derive(Debug)]
pub struct Node {
    pub id: Arc<String>,
    pub state: Arc<Mutex<HashMap<String, NodeState>>>,
    pub listener: Arc<TcpListener>,
    message_sender: Sender<(String, String)>,
    message_receiver: Arc<Mutex<Receiver<(String, String)>>>,
    pub data: Arc<Mutex<Vec<String>>>,
    gossip_digest: GossipDigest
}

impl Node {
    pub fn new(id: String, port: u16) -> Result<Self, io::Error> {
        let listener: TcpListener = TcpListener::bind(format!("127.0.0.1:{}", port))?;
        let mut initial_state: HashMap<String, NodeState> = HashMap::new();
        initial_state.insert(
            id.clone(),
            NodeState {
                heartbeat: 0,
                last_updated: Instant::now(),
            },
        );
        let (sender, receiver) = channel();
        
        Ok(Node {
            id: Arc::new(id),
            state: Arc::new(Mutex::new(initial_state)),
            listener: Arc::new(listener.try_clone()?),
            message_sender: sender,
            message_receiver: Arc::new(Mutex::new(receiver)),
            data: Arc::new(Mutex::new(Vec::new())),
            gossip_digest: GossipDigest { endpoint: listener.local_addr(), heart_beat_state: HeartBeatState { generation: 0, version: 0 } }
        })
    }

    pub fn run(&self) {
        self.start_listener();
        self.start_gossip();
        self.start_discovery();
        self.start_periodic_print();
        self.start_message_processing();
    }

    fn start_listener(&self) {
        let state_clone = Arc::clone(&self.state);
        let id_clone = Arc::clone(&self.id);
        let listener_clone = Arc::clone(&self.listener);
        let sender_clone = self.message_sender.clone();

        thread::spawn(move || {
            for stream in listener_clone.incoming() {
                let state = Arc::clone(&state_clone);
                let id = Arc::clone(&id_clone);
                let sender = sender_clone.clone();
                thread::spawn(move || {
                    if let Ok(mut stream) = stream {
                        Self::handle_connection(&mut stream, &state, &id, &sender);
                    }
                });
            }
        });
    }

    fn start_gossip(&self) {
        let state_clone = Arc::clone(&self.state);
        let id_clone = Arc::clone(&self.id);
        thread::spawn(move || loop {
            thread::sleep(Duration::from_secs(1));
            Self::send_gossip(&state_clone, &id_clone);
        });
    }

    fn start_discovery(&self) {
        let state_clone = Arc::clone(&self.state);
        let id_clone = Arc::clone(&self.id);
        thread::spawn(move || loop {
            thread::sleep(Duration::from_secs(1));
            Self::discover_nodes(&state_clone, &id_clone);
        });
    }

    fn start_periodic_print(&self) {
        let state_clone = Arc::clone(&self.state);
        let id_clone = Arc::clone(&self.id);
        thread::spawn(move || loop {
            thread::sleep(Duration::from_secs(1));
            Self::print_state(&state_clone, &id_clone);
        });
    }

    fn start_message_processing(&self) {
        let message_receiver: Arc<Mutex<Receiver<(String, String)>>> = Arc::clone(&self.message_receiver);
        let data_clone: Arc<Mutex<Vec<String>>> = Arc::clone(&self.data);
        thread::spawn(move || {
            loop {
                if let Ok((_, message)) = message_receiver.lock().unwrap().try_recv() {
                    data_clone.lock().unwrap().push(message.clone());
                    // logica adicional para procesar el mensaje
                    println!("VECTOR RECIBIDO DE ING: {:?}", data_clone);
                } else {
                    thread::sleep(Duration::from_millis(100));
                }
            }
        });
    }

    fn handle_connection(
        stream: &mut TcpStream,
        state: &Arc<Mutex<HashMap<String, NodeState>>>,
        id: &str,
        sender: &Sender<(String, String)>,
    ) {
        let mut buffer = [0; 1024];
        if let Ok(size) = stream.read(&mut buffer) {
            if size > 0 {
                let message = String::from_utf8_lossy(&buffer[..size]);
                let parts: Vec<&str> = message.split(',').collect();
                if parts.len() >= 3 {
                    let node_id = parts[0].to_string();
                    let heartbeat = parts[1].parse::<u64>().unwrap_or(0);
                    let message_type = parts[2];

                    let mut state = state.lock().unwrap();
                    match message_type {
                        "GOSSIP" => {
                            state
                                .entry(node_id.clone())
                                .and_modify(|e| {
                                    if heartbeat > e.heartbeat {
                                        e.heartbeat = heartbeat;
                                        e.last_updated = Instant::now();
                                    }
                                })
                                .or_insert(NodeState {
                                    heartbeat,
                                    last_updated: Instant::now(),
                                });
                            let response = format!("{},{},ACK", id, state[id].heartbeat);
                            stream.write_all(response.as_bytes()).unwrap();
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
                                let custom_message = parts[3..].join(",");
                                sender.send((node_id.clone(), custom_message)).unwrap();
                            }
                            let response = format!("{},{},ACK", id, state[id].heartbeat);
                            stream.write_all(response.as_bytes()).unwrap();
                        }

                        _ => {}
                    }
                }
            }
        }
    }

    pub fn send_custom_message(
        state: &Arc<Mutex<HashMap<String, NodeState>>>,
        from_id: &str,
        to_id: &str,
        message: &str,
    ) {
        let state = state.lock().unwrap();
        if let Ok(mut stream) = TcpStream::connect(format!(
            "127.0.0.1:{}",
            8000 + to_id.parse::<u16>().unwrap_or(0)
        )) {
            let local_heartbeat = state[from_id].heartbeat;
            let message = format!("{},{},CUSTOM,{}", from_id, local_heartbeat, message);
            if stream.write_all(message.as_bytes()).is_ok() {
                let mut response = [0; 1024];
                if stream.read(&mut response).is_ok() {
                    println!("Mensaje enviado correctamente a Node {}", to_id);
                }
            }
        } else {
            println!("No se pudo conectar con Node {}", to_id);
        }
    }

    fn send_gossip(state: &Arc<Mutex<HashMap<String, NodeState>>>, id: &str) {
        let mut state = state.lock().unwrap();

        // aumentamos el heartbeat para saber hace cuanto esta vivo
        if let Some(node_state) = state.get_mut(id) {
            node_state.heartbeat += 1;
            node_state.last_updated = Instant::now();
        };

        let local_heartbeat = state[id].heartbeat;

        for (node_id, node_state) in state.iter_mut() {
            if node_id != id {
                if let Ok(mut stream) = TcpStream::connect(format!(
                    "127.0.0.1:{}",
                    8000 + node_id.parse::<u16>().unwrap_or(0)
                )) {
                    let message = format!("{},{},GOSSIP", id, local_heartbeat);
                    if stream.write_all(message.as_bytes()).is_ok() {
                        let mut response = [0; 1024];
                        if stream.read(&mut response).is_ok() {
                            let response_str = String::from_utf8_lossy(&response);
                            let parts: Vec<&str> = response_str.split(',').collect();
                            if parts.len() == 3 && parts[2] == "ACK" {
                                let remote_heartbeat = parts[1].parse::<u64>().unwrap_or(0);
                                if remote_heartbeat > node_state.heartbeat {
                                    node_state.heartbeat = remote_heartbeat;
                                    node_state.last_updated = Instant::now();
                                }
                            }
                        }
                    }
                }
            }
        }
    }

    fn discover_nodes(state: &Arc<Mutex<HashMap<String, NodeState>>>, id: &str) {
        for i in 1..9 {
            // Intentamos descubrir nodos del 1 al 8
            let node_id = i.to_string();
            if node_id != id {
                if let Ok(mut stream) = TcpStream::connect(format!("127.0.0.1:{}", 8000 + i)) {
                    let local_heartbeat = state.lock().unwrap()[id].heartbeat;
                    let message = format!("{},{},GOSSIP", id, local_heartbeat);
                    if stream.write_all(message.as_bytes()).is_ok() {
                        let mut response = [0; 1024];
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

    fn print_state(state: &Arc<Mutex<HashMap<String, NodeState>>>, id: &str) {
        let state = state.lock().unwrap();
        println!("Node {} - Current cluster state:", id);
        for (node_id, node_state) in state.iter() {
            let status =
                if node_id == id || node_state.last_updated.elapsed() < Duration::from_secs(15) {
                    "ALIVE"
                } else {
                    "DEAD"
                };
            println!(
                "  Node {}: Status: {}, Heartbeat: {}, Last updated: {:.2?} ago",
                node_id,
                status,
                node_state.heartbeat,
                node_state.last_updated.elapsed()
            );
        }
        println!("\n");
    }

    pub fn manage_gossip(&self) -> io::Result<()> {
        Ok(loop {
            let mut input: String = String::new();
            std::io::stdin().read_line(&mut input)?;
            let input: &str = input.trim();
    
            if input.to_lowercase() == "exit" {
                break;
            } else if input.to_lowercase().starts_with("gossip ") {
                self.send_message_between_nodes(input);
            } else {
                println!("Command not found. Use 'gossip <mensaje>' to send a message or 'exit' to finish the program.");
            }
    
            println!("{:?}", self.data);
        })
    }

    fn send_message_between_nodes(&self, input: &str) {
        let parts: Vec<&str> = input.splitn(2, ' ').collect();
    
        if parts.len() == 2 {
            let mut rng: ThreadRng = thread_rng();
            let mut to_id: String = rng.gen_range(1..=3).to_string();
    
            while to_id == self.id.to_string() {
                to_id = rng.gen_range(1..=3).to_string();
            }
    
            let message: &str = parts[1];
    
            self.data
                .lock()
                .expect("Failed to lock the mutex")
                .push(message.to_string());
    
            Node::send_custom_message(&Arc::clone(&self.state), &self.id, to_id.as_str(), message);
        } else {
            println!("Incorrect command. Right example: gossip <message>");
        }
    }
}
