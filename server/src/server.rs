//! Servidor que lee las entradas de un cliente
//! 
//! 
use std::env::args;
use std::io::{self, BufRead, BufReader, Write};
use std::net::{TcpListener, TcpStream};
use std::thread;

fn main() -> Result<(), ()> {
    let argv = args().collect::<Vec<String>>();
    if argv.len() != 2 {
        println!("Cantidad de argumentos inválido");
        let app_name = &argv[0];
        println!("Usage:\n{:?} <puerto>", app_name);
        return Err(());
    }
    let address = "127.0.0.1:".to_owned() + &argv[1];
    if let Err(e) = server_run(&address) {
        eprintln!("Error en el servidor: {}", e);
        return Err(());
    }
    Ok(())
}

fn server_run(address: &str) -> io::Result<()> {
    let listener = TcpListener::bind(address)?;
    println!("Servidor escuchando en {}", address);

    for stream in listener.incoming() {
        match stream {
            Ok(stream) => {
                let addr = stream.peer_addr()?;
                println!("Nuevo cliente conectado: {}", addr);
                thread::spawn(move || {
                    if let Err(e) = handle_client(stream) {
                        eprintln!("Error al manejar cliente {}: {}", addr, e);
                    }
                });
            }
            Err(e) => eprintln!("Error al aceptar conexión: {}", e),
        }
    }
    Ok(())
}

fn handle_client(mut stream: TcpStream) -> io::Result<()> {
    let mut reader = BufReader::new(stream.try_clone()?);
    
    // Hilo para recibir mensajes del cliente
    let recv_handle = thread::spawn(move || -> io::Result<()> {
        let mut buffer = String::new();
        loop {
            buffer.clear();
            match reader.read_line(&mut buffer) {
                Ok(0) => break, // Conexión cerrada
                Ok(_) => {
                    print!("Cliente dijo: {}", buffer);
                    io::stdout().flush()?;
                },
                Err(e) => {
                    eprintln!("Error al leer del cliente: {}", e);
                    break;
                }
            }
        }
        Ok(())
    });

    // Hilo para enviar mensajes al cliente
    let send_handle = thread::spawn(move || -> io::Result<()> {
        let stdin = io::stdin();
        let mut stdin_reader = stdin.lock();
        let mut input = String::new();
        
        loop {
            input.clear();
            if stdin_reader.read_line(&mut input)? == 0 {
                break; // EOF
            }
            
            if input.trim() == "x" {
                break;
            }
            
            stream.write_all(input.as_bytes())?;
        }
        Ok(())
    });

    if let Err(e) = recv_handle.join().unwrap() {
        eprintln!("Error en el hilo de recepción: {}", e);
    }
    if let Err(e) = send_handle.join().unwrap() {
        eprintln!("Error en el hilo de envío: {}", e);
    }

    println!("Conexión cerrada");
    Ok(())
}