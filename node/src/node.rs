use rand::prelude::*;
use std::{
    collections::HashMap,
    io::{Read, Write},
    net::{TcpListener, TcpStream},
    sync::{
        mpsc::{channel, Receiver, Sender},
        Arc, Mutex,
    },
    thread,
    time::{Duration, Instant},
};

#[derive(Clone, Debug)]
struct NodeState {
    heartbeat: u64,
    last_updated: Instant,
}

#[derive(Debug)]
struct Node {
    id: Arc<String>,
    state: Arc<Mutex<HashMap<String, NodeState>>>,
    listener: Arc<TcpListener>,
    message_sender: Sender<(String, String)>,
    message_receiver: Arc<Mutex<Receiver<(String, String)>>>,
    data: Arc<Mutex<Vec<String>>>,
}

impl Node {
    fn new(id: String, port: u16) -> Self {
        let listener = TcpListener::bind(format!("127.0.0.1:{}", port)).expect("Failed to bind");
        let mut initial_state = HashMap::new();
        initial_state.insert(
            id.clone(),
            NodeState {
                heartbeat: 0,
                last_updated: Instant::now(),
            },
        );
        let (sender, receiver) = channel();
        Node {
            id: Arc::new(id),
            state: Arc::new(Mutex::new(initial_state)),
            listener: Arc::new(listener),
            message_sender: sender,
            message_receiver: Arc::new(Mutex::new(receiver)),
            data: Arc::new(Mutex::new(Vec::new())),
        }
    }

    fn run(&self) {
        self.start_listener();
        self.start_gossip();
        self.start_discovery();
        self.start_periodic_print();
        self.start_message_processing();
    }

    fn start_message_processing(&self) {
        let message_receiver = Arc::clone(&self.message_receiver);
        let data_clone = Arc::clone(&self.data);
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

    fn send_custom_message(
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
        state.get_mut(id).map(|node_state| {
            node_state.heartbeat += 1;
            node_state.last_updated = Instant::now();
        });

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
            if &node_id != id {
                if let Ok(mut stream) = TcpStream::connect(format!("127.0.0.1:{}", 8000 + i)) {
                    let local_heartbeat = state.lock().unwrap()[id].heartbeat;
                    let message = format!("{},{},GOSSIP", id, local_heartbeat);
                    if stream.write_all(message.as_bytes()).is_ok() {
                        let mut response = [0; 1024];
                        if stream.read(&mut response).is_ok() {
                            let response_str = String::from_utf8_lossy(&response);
                            let parts: Vec<&str> = response_str.split(',').collect();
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
        println!("");
    }
}

fn main() {
    let args: Vec<String> = std::env::args().collect();
    if args.len() != 2 {
        eprintln!("Usage: {} <node_id>", args[0]);
        std::process::exit(1);
    }

    let node_id = args[1].clone();
    let port = 8000 + node_id.parse::<u16>().unwrap_or(0);
    let node = Node::new(node_id, port);
    let state_clone = Arc::clone(&node.state);
    let id_clone = Arc::clone(&node.id);

    node.run();

    loop {
        let mut input = String::new();
        std::io::stdin().read_line(&mut input).unwrap();
        let input = input.trim();

        if input == "exit" {
            break;
        } else if input.starts_with("gossip ") {
            let parts: Vec<&str> = input.splitn(2, ' ').collect();

            if parts.len() == 2 {
                let mut rng = rand::thread_rng();
                let mut to_id = rng.gen_range(1..=3).to_string();

                while to_id == id_clone.to_string() {
                    to_id = rng.gen_range(1..=3).to_string();
                }

                let message = parts[1];

                node.data.lock().unwrap().push(message.to_string());
                Node::send_custom_message(&state_clone, &id_clone, to_id.as_str(), message);
            } else {
                println!("Uso incorrecto. Ejemplo: gossip <mensaje>");
            }
        } else {
            println!("Comando no reconocido. Use 'gossip <mensaje>' para enviar un mensaje o 'exit' para salir.");
        }
        println!("{:?}", node.data);
    }
}
