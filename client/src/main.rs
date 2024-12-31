use client::client::{client_run, MAX_CLIENT_ARGS, MIN_CLIENT_ARGS};

use std::env::args;

fn main() -> Result<(), Box<dyn std::error::Error>> {
    let argv: Vec<String> = args().collect();

    if argv.len() < MIN_CLIENT_ARGS || argv.len() > MAX_CLIENT_ARGS + 1 {
        println!("Invalid number of arguments");
        println!("Usage: cargo run <host> <port> [user password] [initial_data.txt]");
        return Err("Invalid arguments".into());
    }

    let local_ip = argv[1].clone();
    let port: u16 = argv[2].parse::<u16>().map_err(|_| "Invalid port")?;

    let mut user: Option<String> = None;
    let mut password: Option<String> = None;
    let mut initial_data: Option<String> = None;

    match argv.len() {
        5 => {
            if argv[4].ends_with(".txt") {
                initial_data = Some(argv[4].clone());
            } else {
                user = Some(argv[3].clone());
                password = Some(argv[4].clone());
            }
        }
        6 => {
            user = Some(argv[3].clone());
            password = Some(argv[4].clone());
            initial_data = Some(argv[5].clone());
        }
        _ => {}
    }

    client_run(port, user, password, local_ip, initial_data)?;

    Ok(())
}
