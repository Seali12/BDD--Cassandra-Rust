use client::client::client_run;
use std::env::args;

const CLIENT_ARGS: usize = 3;

fn main() -> Result<(), Box<dyn std::error::Error>> {
    let argv: Vec<String> = args().collect();

    if argv.len() != CLIENT_ARGS {
        println!("Invalid number of arguments");
        println!("Specify host and port");
        return Err("Invalid arguments".into());
    }

    let port: u16 = argv[2].parse::<u16>().map_err(|_| "Invalid port")?;

    client_run(port)?;

    Ok(())
}
