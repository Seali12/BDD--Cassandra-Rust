use node::node::Node;
use std::io;

fn main() -> io::Result<()> {
    let args: Vec<String> = std::env::args().collect();

    if args.len() != 2 {
        eprintln!("Node id must be specified");
        std::process::exit(1);
    }

    let node_id: String = args[1].to_string();
    if node_id == "1"{
        let node: Node = Node::new(node_id,true)?;
        node.run()?;
        node.manage_gossip()?;
    }    else {
        let node: Node = Node::new(node_id,false)?;
        node.run()?;
        node.manage_gossip()?;
    }
    

    Ok(())
}
