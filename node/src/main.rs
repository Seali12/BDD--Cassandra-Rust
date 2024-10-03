use node::node::Node;
use rand::prelude::*;
use std::{
    io,
    sync::Arc,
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

    let node: Node = Node::new(node_id, port)?;
    let id: Arc<String> = Arc::clone(&node.id);
    
    node.run();
    node.manage_gossip();

    Ok(())
}
