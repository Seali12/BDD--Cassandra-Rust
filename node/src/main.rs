use node::node::{Node, NodeState};
use rand::prelude::*;
use std::{
    collections::HashMap,
    io,
    sync::{Arc, Mutex},
};

const BASE_PORT: u16 = 8000;

fn main() -> io::Result<()> {
    let args: Vec<String> = std::env::args().collect();

    if args.len() != 2 {
        eprintln!("Node id must be specified");
        std::process::exit(1);
    }

    let node_id: String = args[1].to_string();
    let port: u16 = BASE_PORT + node_id.parse::<u16>().unwrap_or(0);
    let node: Node = Node::new(node_id, port);
    let state_clone: Arc<Mutex<HashMap<String, NodeState>>> = Arc::clone(&node.state);
    let id_clone: Arc<String> = Arc::clone(&node.id);

    node.run();

    loop {
        let mut input: String = String::new();
        std::io::stdin().read_line(&mut input)?;
        let input: &str = input.trim();

        if input.to_lowercase() == "exit" {
            break;
        } else if input.to_lowercase().starts_with("gossip ") {
            let parts: Vec<&str> = input.splitn(2, ' ').collect();

            if parts.len() == 2 {
                let mut rng: ThreadRng = thread_rng();
                let mut to_id: String = rng.gen_range(1..=3).to_string();

                while to_id == id_clone.to_string() {
                    to_id = rng.gen_range(1..=3).to_string();
                }

                let message: &str = parts[1];

                node.data
                    .lock()
                    .expect("Failed to lock the mutex")
                    .push(message.to_string());

                Node::send_custom_message(&state_clone, &id_clone, to_id.as_str(), message);
            } else {
                println!("Incorrect command. Right example: gossip <message>");
            }
        } else {
            println!("Command not found. Use 'gossip <mensaje>' to send a message or 'exit' to finish the program.");
        }

        println!("{:?}", node.data);
    }

    Ok(())
}
