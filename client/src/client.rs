//! A struct representing a `Client` that manages a TCP connection with a
//! specified node, including reading and sending commands to other nodes.

use lib::cql::errors::ErrorCql;
use lib::flight_updater::start_flight_updates;
use lib::protocols::native_protocol::{Frame, OpCode};

use rand::{rngs::ThreadRng, seq::SliceRandom, thread_rng};
use std::io::Read;
use std::net::TcpListener;
use std::{
    convert::TryInto,
    io::{self, BufRead, BufReader, Write},
    net::TcpStream,
    sync::{
        mpsc::{channel, Sender},
        Arc, Mutex, MutexGuard,
    },
    thread::{self, JoinHandle},
    time::Duration,
};

use aes::cipher::{BlockDecrypt, BlockEncrypt, KeyInit};
use aes::{cipher::generic_array::GenericArray, Aes128};

fn get_fixed_key() -> [u8; 16] {
    let key = "encriptacionkey1"; // Clave fija
    let mut key_bytes = [0u8; 16];
    key_bytes.copy_from_slice(key.as_bytes());
    key_bytes
}

fn encrypt_message(message: &str) -> Vec<u8> {
    let key = get_fixed_key(); // Generar la clave fija
    let cipher = Aes128::new(GenericArray::from_slice(&key));

    let mut buffer = message.as_bytes().to_vec();

    // Asegurar que el tamaño sea múltiplo de 16 bytes (bloques de AES)
    let padding_length = 16 - (buffer.len() % 16);
    buffer.extend(vec![0; padding_length]);

    // Encriptar cada bloque
    let mut encrypted_message = Vec::new();
    for chunk in buffer.chunks_exact_mut(16) {
        let mut block = GenericArray::clone_from_slice(chunk);
        cipher.encrypt_block(&mut block);
        encrypted_message.extend_from_slice(&block);
    }

    encrypted_message
}

fn decrypt_message(encrypted_data: &[u8]) -> String {
    let key = get_fixed_key(); // Generar la clave fija
    let cipher = Aes128::new(GenericArray::from_slice(&key));

    let mut decrypted_message = Vec::new();

    // Desencriptar cada bloque
    for chunk in encrypted_data.chunks_exact(16) {
        let mut block = GenericArray::clone_from_slice(chunk);
        cipher.decrypt_block(&mut block);
        decrypted_message.extend_from_slice(&block);
    }

    // Eliminar el padding (ceros)
    let message = String::from_utf8(decrypted_message)
        .unwrap_or_else(|_| "Error al decodificar el mensaje".to_string());

    message.trim_end_matches('\0').to_string()
}


const BASE_PORT: u16 = 8000;
const LOCALHOST: &str = "127.0.0.1";
/// A struct representing a `Client` that manages a TCP connection with a
/// specified node, including reading and sending commands to other nodes.
/// the TCPStream is for send messages, reader is for reading messages
/// current_node is the Identificator of the actual node
/// and a list of nodes available
pub struct Client {
    /// The TCP stream for sending messages.
    stream: Mutex<TcpStream>,
    /// A buffered reader for reading messages.
    reader: Mutex<BufReader<TcpStream>>,
    /// The current node ID associated with this client
    current_node: Mutex<u16>,
    /// A list of available node IDs that this client can connect to.
    available_nodes: Vec<u16>,
}

impl Client {
    /// Creates a new `Client` instance, attempting to connect to the specified port.
    ///
    /// # Arguments
    /// * `port` - The port number to connect to.
    ///
    /// # Returns
    /// Returns a `Result` with an `Arc` to the `Client` instance if the connection is successful,
    /// or an `io::Error` if the connection fails.
    pub fn new(port: u16) -> io::Result<Arc<Self>> {
        let address: String = format!("{}:{}", LOCALHOST, port);
        let stream: TcpStream = TcpStream::connect(address)?;
        let reader: BufReader<TcpStream> = BufReader::new(stream.try_clone()?);
        let current_node: u16 = port - BASE_PORT;
        let available_nodes: Vec<u16> = vec![1, 2, 3, 4, 5, 6, 7, 8];

        Ok(Arc::new(Self {
            stream: Mutex::new(stream),
            reader: Mutex::new(reader),
            current_node: Mutex::new(current_node),
            available_nodes,
        }))
    }

    fn reconnect_node(
        &self,
        node: u16,
        port: u16,
        reconnected: &mut bool,
        new_stream: TcpStream,
    ) -> io::Result<()> {
        println!("Reconnected to node: {} (port {})", node, port);
        let mut stream: MutexGuard<'_, TcpStream> = self
            .stream
            .lock()
            .map_err(|e| io::Error::new(io::ErrorKind::Other, format!("Lock error: {:?}", e)))?;
        *stream = new_stream;

        let mut reader: MutexGuard<'_, BufReader<TcpStream>> = self
            .reader
            .lock()
            .map_err(|e| io::Error::new(io::ErrorKind::Other, format!("Lock error: {:?}", e)))?;
        *reader = BufReader::new(stream.try_clone()?);

        *self
            .current_node
            .lock()
            .map_err(|e| io::Error::new(io::ErrorKind::Other, format!("Lock error: {:?}", e)))? =
            node;
        *reconnected = true;

        Ok(())
    }

    fn verify_reconnection(&self, nodes: Vec<u16>, reconnected: &mut bool) -> io::Result<()> {
        for &node in &nodes {
            let port: u16 = BASE_PORT + node;
            let address: String = format!("{}:{}", LOCALHOST, port);
            println!("Attempting to connect to node {} at port {}", node, port);

            match TcpStream::connect_timeout(
                &address.parse().map_err(|e| {
                    io::Error::new(
                        io::ErrorKind::Other,
                        format!("Address parse error: {:?}", e),
                    )
                })?,
                Duration::from_secs(5),
            ) {
                Ok(new_stream) => {
                    println!("Successfully connected to node {} at port {}", node, port);
                    self.reconnect_node(node, port, reconnected, new_stream)?;
                    return Ok(()); // Retornamos inmediatamente al encontrar un nodo disponible
                }
                Err(e) => {
                    println!("Failed to connect to node {} at port {}: {}", node, port, e);
                    continue;
                }
            }
        }
        Ok(())
    }

    fn reconnect(&self) -> io::Result<()> {
        let mut rng: ThreadRng = thread_rng();
        let mut reconnected: bool = false;

        while !reconnected {
            let mut nodes: Vec<u16> = self.available_nodes.clone();
            nodes.shuffle(&mut rng);

            self.verify_reconnection(nodes, &mut reconnected)?;

            if !reconnected {
                println!("No available nodes. Retrying in 2 seconds...");
                thread::sleep(Duration::from_secs(2));
            }
        }

        send_startup(&self.stream)
    }
    fn handle_connection_error(&self) -> io::Result<()> {
        println!("Connection lost. Attempting to reconnect...");
        self.reconnect()
    }
    /// Spawns a new thread to handle reading data from the client connection.
    /// If the node dies it handle the connection to a new available node.
    pub fn manage_reading(
        &self,
        recv_client: Arc<Self>,
        tx: Sender<()>,
    ) -> JoinHandle<Result<(), io::Error>> {
        thread::spawn(move || -> io::Result<()> {
            loop {
                let mut reader: MutexGuard<'_, BufReader<TcpStream>> =
                    recv_client.reader.lock().map_err(|e| {
                        io::Error::new(io::ErrorKind::Other, format!("Lock error: {:?}", e))
                    })?;
                println!("READER: {:?}", reader);
                println!("LLEGO A MANAGE");
                // Leer datos encriptados desde el reader original
                let mut encrypted_buffer = Vec::new();
                reader.read_to_end(&mut encrypted_buffer).map_err(|e| {
                    io::Error::new(io::ErrorKind::Other, format!("Read error: {:?}", e))
                })?;

                println!("encripted buffer: {:?}", encrypted_buffer);
    
                // Desencriptar el mensaje
                let decrypted_message = decrypt_message(&encrypted_buffer);
                
                println!("decrypted buffer: {:?}", decrypted_message);

                // Crear un nuevo BufReader con los datos desencriptados
                let mut decrypted_reader = BufReader::new(decrypted_message.as_bytes());
                

                println!("BUFFER DECRIPT: {:?}", decrypted_reader);
                match Frame::from_reader(&mut decrypted_reader) {
                    
                    Ok(frame) => {
                        println!("FRAME QUE LE LLEGO AL CLIENTE: {:?}", frame);
                        handle_response(frame)?},
                    Err(e) => {
                        if e.kind() == io::ErrorKind::UnexpectedEof
                            || e.kind() == io::ErrorKind::ConnectionReset
                        {
                            drop(reader);
    
                            if let Err(reconnect_err) = recv_client.handle_connection_error() {
                                eprintln!("Failed to reconnect: {}", reconnect_err);
                                break;
                            }
                        } else {
                            eprintln!("Error reading frame: {}", e);
                            break;
                        }
                    }
                }
            }
    
            tx.send(()).map_err(|e| {
                io::Error::new(
                    io::ErrorKind::Other,
                    format!("Error while waiting to send a value: {:?}", e),
                )
            })?;
    
            Ok(())
        })
    }
    
    /// Process a query and send it to the node
    pub fn send_command(send_client: &Arc<Self>, input: &str) -> io::Result<()> {
        let mut stream: MutexGuard<'_, TcpStream> = send_client
            .stream
            .lock()
            .map_err(|e| io::Error::new(io::ErrorKind::Other, format!("Lock error: {:?}", e)))?;

        send_query(&mut stream, input)?;

        Ok(())
    }
}
/// Creates a client instance connected to the specified server port and
/// starts several threads for managing different tasks:
/// - It sends an initial startup command to the server.
/// - It listens for incoming queries from the user interface on port 8999.
/// - It sets up a thread to handle reading responses from the server.
/// - It sets up separate threads to manage commands from the user interface and from standard input (stdin).
///
/// Once all tasks are set up, it manages the closure of these threads gracefully.
///
pub fn client_run(port: u16) -> io::Result<()> {
    let client: Arc<Client> = Client::new(port)?;
    println!("Connected to server at {}:{}", LOCALHOST, port);
    send_startup(&client.stream)?;
    let (tx, rx) = channel();

    if port == 8001 {
        start_flight_updates()?;
    }
    let ui_port = 8998 + (port - BASE_PORT);

    let listener = TcpListener::bind(format!("127.0.0.1:{}", ui_port))?;

    let recv_client: Arc<Client> = Arc::clone(&client);
    let recv_handle: JoinHandle<Result<(), io::Error>> = client.manage_reading(recv_client, tx);

    // Thread para leer del socket TCP
    let socket_handle = manage_command_sending_from_ui(&client, listener);

    // Thread para leer de stdin
    let stdin_handle = manage_command_sending(client);

    handle_close_connection(rx, recv_handle, socket_handle, stdin_handle)?;
    Ok(())
}

fn handle_close_connection(
    rx: std::sync::mpsc::Receiver<()>,
    recv_handle: JoinHandle<Result<(), io::Error>>,
    socket_handle: JoinHandle<Result<(), io::Error>>,
    stdin_handle: JoinHandle<Result<(), io::Error>>,
) -> Result<(), io::Error> {
    rx.recv().map_err(|e| {
        io::Error::new(
            io::ErrorKind::Other,
            format!("Error while waiting to receive a value: {:?}", e),
        )
    })?;
    if let Err(e) = recv_handle.join().map_err(|e| {
        io::Error::new(
            io::ErrorKind::Other,
            format!("Error in receiver handler: {:?}", e),
        )
    })? {
        eprintln!("Error in receive thread: {}", e);
    }

    if let Err(e) = socket_handle.join().map_err(|e| {
        io::Error::new(
            io::ErrorKind::Other,
            format!("Error in socket handler: {:?}", e),
        )
    })? {
        eprintln!("Error in socket thread: {}", e);
    }

    if let Err(e) = stdin_handle.join().map_err(|e| {
        io::Error::new(
            io::ErrorKind::Other,
            format!("Error in stdin handler: {:?}", e),
        )
    })? {
        eprintln!("Error in stdin thread: {}", e);
    }
    println!("Connection closed");
    Ok(())
}

fn manage_command_sending_from_ui(
    client: &Arc<Client>,
    listener: TcpListener,
) -> JoinHandle<Result<(), io::Error>> {
    let send_client_socket: Arc<Client> = Arc::clone(client);
    thread::spawn(move || -> io::Result<()> {
        for stream in listener.incoming() {
            match stream {
                Ok(stream) => {
                    let mut reader = BufReader::new(stream);
                    let mut query = String::new();
                    reader.read_line(&mut query)?;

                    if query.ends_with('\n') {
                        query.pop();
                    }

                    println!("Received query from UI: {}", query);

                    if query.to_lowercase() == "x" {
                        break;
                    }

                    if let Err(e) = Client::send_command(&send_client_socket, &query) {
                        if handle_send_error(&send_client_socket, e)? {
                            break;
                        }
                    }
                }
                Err(e) => {
                    eprintln!("Error accepting connection: {}", e);
                    continue;
                }
            }
        }
        Ok(())
    })
}

fn manage_command_sending(client: Arc<Client>) -> JoinHandle<Result<(), io::Error>> {
    let send_client_stdin: Arc<Client> = Arc::clone(&client);
    let stdin_handle: JoinHandle<Result<(), io::Error>> =
        thread::spawn(move || -> io::Result<()> {
            let stdin: io::Stdin = io::stdin();
            let mut stdin_reader: io::StdinLock<'_> = stdin.lock();

            loop {
                let input: String = read_input(&mut stdin_reader)?;

                if input.to_lowercase() == "x" {
                    break;
                }

                if let Err(e) = Client::send_command(&send_client_stdin, &input) {
                    if handle_send_error(&send_client_stdin, e)? {
                        break;
                    }
                }
            }
            Ok(())
        });
    stdin_handle
}

fn handle_send_error(send_client: &Arc<Client>, error: io::Error) -> io::Result<bool> {
    if error.kind() == io::ErrorKind::BrokenPipe || error.kind() == io::ErrorKind::ConnectionReset {
        if let Err(reconnect_err) = send_client.handle_connection_error() {
            eprintln!("Failed to reconnect: {}", reconnect_err);

            return Ok(true);
        }
    } else {
        eprintln!("Error sending query: {}", error);

        return Ok(true);
    }
    Ok(false)
}

fn read_input(stdin_reader: &mut io::StdinLock) -> io::Result<String> {
    let mut input: String = String::new();

    if stdin_reader.read_line(&mut input)? == 0 {
        return Err(io::Error::new(
            io::ErrorKind::UnexpectedEof,
            "EOF encountered",
        ));
    }

    Ok(input.trim().to_string())
}

/// Envia el startup arbitrariamente cuando se inicia una conexion
fn send_startup(stream: &Mutex<TcpStream>) -> io::Result<()> {
    let mut body: Vec<u8> = Vec::new();

    body.extend_from_slice(&(1u16).to_be_bytes());

    let key: &str = "CQL_VERSION";
    body.extend_from_slice(&(key.len() as u16).to_be_bytes());
    body.extend_from_slice(key.as_bytes());

    let value: &str = "3.0.0";
    body.extend_from_slice(&(value.len() as u16).to_be_bytes());
    body.extend_from_slice(value.as_bytes());
    let frame: Frame = Frame::new(OpCode::Startup, body);

    println!("FRAME : {:?}", frame);
    let frame_bytes = frame.to_bytes();
    let encrypted_frame = encrypt_message(&String::from_utf8_lossy(&frame_bytes));
    println!("ENPRYPTED FRAME : {:?}", encrypted_frame);

    let mut stream_guard: MutexGuard<'_, TcpStream> = stream
        .try_lock()
        .map_err(|e| io::Error::new(io::ErrorKind::Other, format!("Lock error: {:?}", e)))?;

    stream_guard.write_all(&encrypted_frame)?;
    stream_guard.flush()?;

    println!("Sent STARTUP message");

    Ok(())
}

fn send_query(stream: &mut TcpStream, query: &str) -> io::Result<()> {
    let mut body: Vec<u8> = Vec::new();

    body.extend_from_slice(&(query.len() as i32).to_be_bytes());
    body.extend_from_slice(query.as_bytes());
    body.extend_from_slice(&(0x0001u16).to_be_bytes()); // Consistencia uno
    body.push(0); // Flags

    let frame: Frame = Frame::new(OpCode::Query, body);
    let frame_bytes = frame.to_bytes();
    let encrypted_frame = encrypt_message(&String::from_utf8_lossy(&frame_bytes));

    stream.write_all(&encrypted_frame)?;
    stream.flush()?;

    println!("Sent QUERY: {}", query);
    Ok(())
}

fn handle_response(frame: Frame) -> io::Result<()> {
    match frame.opcode {
        OpCode::Error => println!("Error: {}", String::from_utf8_lossy(&frame.body[4..])),
        OpCode::Ready => println!("Ready"),
        OpCode::Result => handle_result(&frame.body)?,
        _ => println!("Received response with opcode: {:?}", frame.opcode),
    };

    Ok(())
}

fn handle_result(body: &[u8]) -> io::Result<()> {
    let kind: i32 = i32::from_be_bytes(
        body[0..4]
            .try_into()
            .map_err(|e| io::Error::new(io::ErrorKind::Other, format!("Slice error: {:?}", e)))?,
    );

    match kind {
        1 => println!("Resultado vacío"),
        2 => parse_rows_result(&body[4..])?,
        3 => println!("Set keyspace: {}", String::from_utf8_lossy(&body[4..])),
        4 => println!("Prepared"),
        5 => println!("Schema change"),
        6 => println!("Table created"),
        _ => println!("Tipo de resultado desconocido: {}", kind),
    };

    Ok(())
}

fn parse_rows_result(body: &[u8]) -> io::Result<()> {
    let mut offset = 4;
    offset += 4;
    let (columns_count, column_specs) = parse_columns(body, &mut offset)?;

    // Sumamos 4 mas al offset antes para compensar por que ahora parse_string lo aumenta una vez
    offset += 4;
    // Parse and print rows
    let rows_count = parse_rows(body, offset, column_specs)?;

    println!(
        "Rows result: {} columns, {} rows",
        columns_count, rows_count
    );
    Ok(())
}

fn parse_rows(body: &[u8], mut offset: usize, column_specs: Vec<String>) -> Result<i32, io::Error> {
    let rows_count = i32::from_be_bytes(
        body[offset..offset + 4]
            .try_into()
            .map_err(|e| io::Error::new(io::ErrorKind::Other, format!("Slice error: {:?}", e)))?,
    );
    offset += 4;
    for _ in 0..rows_count {
        let mut row_values = Vec::new();
        for _ in &column_specs {
            let (value, value_len) = parse_value(&body[offset..])?;
            row_values.push(value);
            offset += value_len;
        }
        println!("{}", row_values.join(", "));
    }
    Ok(rows_count)
}

fn parse_columns(body: &[u8], offset: &mut usize) -> Result<(i32, Vec<String>), io::Error> {
    let columns_count = i32::from_be_bytes(
        body[*offset..*offset + 4]
            .try_into()
            .map_err(|e| io::Error::new(io::ErrorKind::Other, format!("Slice error: {:?}", e)))?,
    );
    *offset += 4;
    let mut column_specs: Vec<String> = Vec::new();
    for _ in 0..columns_count {
        let (col_name, col_name_len) = parse_string(&body[*offset..])?;
        *offset += col_name_len;
        column_specs.push(col_name);
    }
    if column_specs.len() == 1 {
        let error_message = column_specs[0].as_str();
        if error_message.contains("INVALID_TABLE") {
            println!("Error: {}", ErrorCql::InvalidTable);
            return Ok((0, Vec::new()));
        }
    }
    println!("{}", column_specs.join(", "));
    Ok((columns_count, column_specs))
}

fn parse_string(data: &[u8]) -> io::Result<(String, usize)> {
    let len: usize = u16::from_be_bytes(
        data[0..2]
            .try_into()
            .map_err(|e| io::Error::new(io::ErrorKind::Other, format!("Slice error: {:?}", e)))?,
    ) as usize;
    let string: String = String::from_utf8_lossy(&data[2..2 + len]).to_string();

    Ok((string, 2 + len))
}

fn parse_value(data: &[u8]) -> io::Result<(String, usize)> {
    let len: usize = i32::from_be_bytes(
        data[0..4]
            .try_into()
            .map_err(|e| io::Error::new(io::ErrorKind::Other, format!("Slice error: {:?}", e)))?,
    ) as usize;

    if len == 0xFFFFFFFF {
        return Ok(("NULL".to_string(), 4));
    }

    let value: String = String::from_utf8_lossy(&data[4..4 + len]).to_string();

    Ok((value, 4 + len))
}

#[cfg(test)]
mod tests {
    use crate::client::{handle_response, parse_columns, parse_rows, parse_string};
    use lib::protocols::native_protocol::{Frame, OpCode};
    use std::io;

    #[test]
    fn assert_frame_is_correctly_converted_to_bytes() {
        let header_size: usize = 9;
        let body: Vec<u8> = vec![1, 2, 3];
        let frame: Frame = Frame::new(OpCode::Query, body);
        let bytes: Vec<u8> = frame.to_bytes();

        assert_eq!(bytes.len(), header_size + 3);
        assert_eq!(bytes[0], 0x03);
        assert_eq!(bytes[4], OpCode::Query as u8);
    }

    #[test]
    fn assert_string_is_parsed_correctly() {
        let data: Vec<u8> = vec![0, 6, b'p', b'a', b'r', b's', b'e', b'o'];
        let result: Result<(String, usize), io::Error> = parse_string(&data);

        assert!(result.is_ok());

        let (string, len) = result.unwrap();

        assert_eq!(string, "parseo");
        assert_eq!(len, 8);
    }

    #[test]
    fn assert_response_error_is_handled_correctly() {
        let mut body: Vec<u8> = Vec::new();

        body.extend_from_slice(&[0, 0, 0, 4]);
        body.extend_from_slice(b"Test error");

        let frame: Frame = Frame::new(OpCode::Error, body);

        assert!(handle_response(frame).is_ok());
    }

    #[test]
    fn assert_columns_are_parsed_correctly() {
        let mut body: Vec<u8> = Vec::new();

        body.extend_from_slice(&[0, 0, 0, 2]);
        body.extend_from_slice(&[0, 3, b'c', b'o', b'l', 0, 3, b'v', b'a', b'l']);

        let mut offset: usize = 0;

        let result: Result<(i32, Vec<String>), io::Error> = parse_columns(&body, &mut offset);

        assert!(result.is_ok());

        let (count, specs) = result.unwrap();

        assert_eq!(count, 2);
        assert_eq!(specs, vec!["col", "val"]);
    }
    #[test]
    fn assert_rows_are_parsed_correctly() {
        let mut body: Vec<u8> = Vec::new();

        body.extend_from_slice(&[0, 0, 0, 1]);
        body.extend_from_slice(&[0, 0, 0, 3, b'1', b'2', b'3']);
        body.extend_from_slice(&[0, 0, 0, 3, b'a', b'b', b'c']);

        let column_specs: Vec<String> = vec!["col1".to_string(), "col2".to_string()];

        let result: Result<i32, io::Error> = parse_rows(&body, 0, column_specs);

        assert!(result.is_ok());
        assert_eq!(result.unwrap(), 1);
    }
}
