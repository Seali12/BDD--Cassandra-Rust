use node::node::Node;
use std::io;

fn main() -> io::Result<()> {
    let args: Vec<String> = std::env::args().collect();

    if args.len() != 2 {
        eprintln!("Node id must be specified");
        std::process::exit(1);
    }

    let node_id: String = args[1].to_string();

    let is_seed_node: bool = if node_id == "1" {
        true
    } else {
        false
    };

    let node: Node = Node::new(node_id, is_seed_node)?;
    node.run()?;
    node.manage_gossip()?;
    

    Ok(())
}
