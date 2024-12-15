use client::client::{client_run, MAX_CLIENT_ARGS, MIN_CLIENT_ARGS};

use std::env::args;

fn main() -> Result<(), Box<dyn std::error::Error>> {
    let argv: Vec<String> = args().collect();

    if argv.len() < MIN_CLIENT_ARGS || argv.len() > MAX_CLIENT_ARGS {
        println!("Invalid number of arguments");
        println!("Specify at least host and port (user and password only if required)");
        return Err("Invalid arguments".into());
    }
    let local_ip = argv[1].clone();
    let port: u16 = argv[2].parse::<u16>().map_err(|_| "Invalid port")?;

    let mut user: Option<String> = None;
    let mut password: Option<String> = None;

    if argv.len() == MAX_CLIENT_ARGS {
        user = Some(argv[3].clone());
        password = Some(argv[4].clone());
    }

    client_run(port, user, password,local_ip)?;

    Ok(())
}
