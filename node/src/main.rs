use node::node::Node;
use std::io;

use lib::configuration::Configuration;

fn main() -> io::Result<()> {
    let configuration: Configuration = Configuration::from_argv()?;

    if let Some(node_id) = configuration.get::<String>("node_id") {
        let mut node: Node = Node::new(node_id, configuration)?;

        if let Some(path_accounts_file) = node.configuration.get::<String>("accounts_file") {
            if let Err(e) = node.load_accounts(path_accounts_file) {
                eprintln!("Error loading accounts: {}", e);

                return Ok(());
            }

            println!("Accounts loaded successfully");
        }

        node.run().unwrap_or_else(|e| {
            println!("An unexpected error ocurred: {e}");
            std::process::exit(1);
        });

        node.manage_input()?;
    } else {
        println!("Node id has not been specified. Run again the program this way: cargo run node_id=number")
    }

    Ok(())
}