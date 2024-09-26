//! Abre un puerto TCP en el puerto asignado por argv.
//! imprime por pantalla el mensaje de cliente aceptado

use std::env::args;
use std::io::{BufRead, BufReader, Read};
use std::net::{TcpListener, TcpStream};



fn main() -> Result<(), ()> {
    let argv = args().collect::<Vec<String>>();
    if argv.len() != 2 {
        println!("Cantidad de argumentos inválido");
        let app_name = &argv[0];
        println!("Usage:\n{:?} <puerto>" ,app_name);
        return Err(());
    }
    let address = "127.0.0.1:".to_owned() + &argv[1];
    server_run(&address).unwrap();
    Ok(())
}

fn server_run(address: &str) -> std::io::Result<()> {
    let listener = TcpListener::bind(address)?;
    println!("Servidor escuchando en {}", address);

    // Aceptar solo un cliente-> si quiero mas de 1, uso incomming en un for
    match listener.accept() {
        Ok((mut client_socket, client_addr)) => {
            println!("New client, addres : {:?}", client_addr);
            handle_one_client(&mut client_socket)?;
        }
        Err(e) => println!("Error  {}", e),
    }

    Ok(())
}

fn handle_one_client(stream: &mut dyn Read) -> std::io::Result<()> {
    let reader = BufReader::new(stream);
    for line in reader.lines() {
        match line {
            Ok(line) => println!("Recibido: {:?}", line),
            Err(e) => println!("Error : {}", e),
        }
    }
    Ok(())
}