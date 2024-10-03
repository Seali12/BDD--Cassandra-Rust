use rand::prelude::*;

use std::sync::Arc;

use node::node::Node;

fn main() {
    let args: Vec<String> = std::env::args().collect();
    if args.len() != 2 {
        eprintln!("Usage: {} <node_id>", args[0]);
        std::process::exit(1);
    }

    let node_id: String = args[1].clone();
    let port: u16 = 8000 + node_id.parse::<u16>().unwrap_or(0);
    let node: Node = Node::new(node_id, port);
    let state_clone = Arc::clone(&node.state);
    let id_clone: Arc<String> = Arc::clone(&node.id);

    node.run();

    loop {
        let mut input: String = String::new();
        std::io::stdin().read_line(&mut input).unwrap();
        let input: &str = input.trim();

        if input == "exit" {
            break;
        } else if input.starts_with("gossip ") {
            let parts: Vec<&str> = input.splitn(2, ' ').collect();

            if parts.len() == 2 {
                let mut rng: rand::prelude::ThreadRng = rand::thread_rng();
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