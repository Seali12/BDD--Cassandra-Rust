use node::node::Node;
use std::io;

fn main() -> io::Result<()> {
    let args: Vec<String> = std::env::args().collect();

    if args.len() != 2 {
        eprintln!("Node id must be specified");
        std::process::exit(1);
    }

    let node_id: String = args[1].to_string();

    let node: Node = Node::new(node_id)?;
    node.run().unwrap_or_else(|e| {
        println!("An unexpected error ocurred: {e}");
        std::process::exit(1);
    });
    node.manage_input()?;

    Ok(())
}
