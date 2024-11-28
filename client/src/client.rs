//! A struct representing a `Client` that manages a TCP connection with a
//! specified node, including reading and sending commands to other nodes.
//!
//! //only address and port are specified
pub const MIN_CLIENT_ARGS: usize = 3;
// user and password are specified
pub const MAX_CLIENT_ARGS: usize = 5;

use lib::{
    account::add_user_and_password_if_existent,
    cql::errors::ErrorCql,
    crypto::{decrypt_message, encrypt_message, frame_to_string, string_to_frame},
    flight_updater::start_flight_updates,
    protocols::native_protocol::{Frame, OpCode}
};

use rand::{rngs::ThreadRng, seq::SliceRandom, thread_rng};

use std::{
    convert::TryInto,
    io::{self, Read, BufRead, BufReader, Write},
    net::{TcpStream, TcpListener},
    sync::{
        mpsc::{channel, Sender, Receiver},
        Arc, Mutex, MutexGuard,
    },
    thread::{self, JoinHandle},
    time::Duration,
};

const BUFFER_SIZE: usize = 8192;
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
    pub port: u16,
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
            port,
        }))
    }

    /// Exceute the connection to the node with the specified port
    ///  and the user and password
    ///
    pub fn connect(port: &u16) -> io::Result<()> {
        Self::connect_with_user_and_pass(port, None, None)
    }

    /// Exceute client run with a user and password
    pub fn connect_with_user_and_pass(
        port: &u16,
        user: Option<String>,
        pass: Option<String>,
    ) -> io::Result<()> {
        client_run(*port, user, pass)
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
            if node == 1 {
                continue;
            }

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

                    return Ok(());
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
        tx_auth: Sender<bool>,
        tx_require_auth: Sender<bool>,
        result_tx: Sender<String>,
    ) -> JoinHandle<io::Result<()>> {
        thread::spawn(move || -> io::Result<()> {
            loop {
                let mut reader: MutexGuard<'_, BufReader<TcpStream>> = recv_client.reader.lock().map_err(|e| {
                    io::Error::new(io::ErrorKind::Other, format!("Lock error: {:?}", e))
                })?;

                let mut buffer: Vec<u8> = vec![0; BUFFER_SIZE];

                match reader.read(&mut buffer) {
                    Ok(0) => {
                        if let Err(e) = Self::handle_reconnection(&recv_client, reader, &tx) {
                            eprintln!("Error en la reconexión: {}", e);
                            break;
                        }
                    }
                    Ok(size) => {
                        if let Err(e) = Self::process_message(
                            &buffer[..size],
                            tx_auth.clone(),
                            tx_require_auth.clone(),
                            result_tx.clone(),
                        ) {
                            eprintln!("Error procesando mensaje: {}", e);
                        }
                    }
                    Err(e) => {
                        if e.kind() == io::ErrorKind::ConnectionReset {
                            if let Err(e) = Self::handle_reconnection(&recv_client, reader, &tx) {
                                eprintln!("Error en la reconexión: {}", e);
                                break;
                            }
                        } else {
                            eprintln!("Error de lectura: {}", e);
                        }
                    }
                }

                thread::sleep(Duration::from_millis(100));
            }

            Ok(())
        })
    }

    fn handle_reconnection(
        recv_client: &Arc<Client>,
        reader: MutexGuard<'_, BufReader<TcpStream>>,
        tx: &Sender<()>,
    ) -> io::Result<()> {
        println!("Intentando reconexion a otro nodo...");

        drop(reader);

        match recv_client.reconnect() {
            Ok(_) => {
                println!("Reconexion exitosa");

                Ok(())
            }
            Err(e) => {
                let _ = tx.send(());

                Err(e)
            }
        }
    }

    fn process_message(
        encrypted_buffer: &[u8],
        tx_auth: Sender<bool>,
        tx_require_auth: Sender<bool>,
        result_tx: Sender<String>,
    ) -> io::Result<()> {
        let decrypted_message: String = decrypt_message(encrypted_buffer);

        match string_to_frame(&decrypted_message) {
            Ok(frame) => {
                let fila_leida: String = handle_response(frame, tx_auth.clone(), tx_require_auth.clone())?;

                result_tx.send(fila_leida).map_err(|e| {
                    io::Error::new(
                        io::ErrorKind::Other,
                        format!("Error while sending fila_leida: {:?}", e),
                    )
                })?;

                Ok(())
            }
            Err(e) => {
                eprintln!("Error decodificando frame: {}", e);
                Err(io::Error::new(io::ErrorKind::InvalidData, e))
            }
        }
    }

    /// Process a query and send it to the node
    pub fn send_command(
        send_client: &Arc<Self>,
        input: &str,
        user: &Option<String>,
        password: &Option<String>,
    ) -> io::Result<()> {
        let mut stream: MutexGuard<'_, TcpStream> = send_client
            .stream
            .lock()
            .map_err(|e| io::Error::new(io::ErrorKind::Other, format!("Lock error: {:?}", e)))?;
        
        send_query(&mut stream, input, user, password)?;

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
pub fn client_run(port: u16, user: Option<String>, password: Option<String>) -> io::Result<()> {
    let client: Arc<Client> = Client::new(port)?;

    println!("Connected to server at {}:{}", LOCALHOST, port);

    send_startup(&client.stream)?;

    let ui_port: u16 = 8998 + (port - BASE_PORT);
    let listener: TcpListener = TcpListener::bind(format!("127.0.0.1:{}", ui_port))?;

    let (tx_auth, rx_auth) = channel::<bool>();
    let (tx_require_auth, rx_require_auth) = channel::<bool>();
    let (result_tx, result_rx) = channel();

    let recv_client: Arc<Client> = Arc::clone(&client);
    
    let socket_handle: JoinHandle<io::Result<()>> =
        manage_command_sending_from_ui(&client, listener, user.clone(), password.clone()); // Thread para leer del socket TCP

    let (tx, rx) = channel();

    if port == 8001 {
        start_flight_updates()?;

        let recv_handle: JoinHandle<io::Result<()>> =
            client.manage_reading(recv_client, tx, tx_auth, tx_require_auth, result_tx);
        
        let stdin_handle: JoinHandle<io::Result<()>> = manage_command_sending(client, user, password, rx_auth, rx_require_auth); // Thread para leer de stdin
        
        let handle_ui: JoinHandle<io::Result<()>> = thread::spawn(|| Ok(()));
        
        handle_close_connection(rx, recv_handle, socket_handle, stdin_handle, handle_ui)?;
    } else {
        let recv_handle: JoinHandle<io::Result<()>> =
            client.manage_reading(recv_client, tx, tx_auth, tx_require_auth, result_tx);
        
        let stdin_handle: JoinHandle<io::Result<()>> = manage_command_sending(client, user, password, rx_auth, rx_require_auth);
        
        let handle_ui: JoinHandle<io::Result<()>> = send_rows_to_ui(result_rx);
        
        handle_close_connection(rx, recv_handle, socket_handle, stdin_handle, handle_ui)?;
    }

    Ok(())
}

const MAX_RETRIES: u32 = 5;
const RETRY_DELAY_MS: u64 = 1000;

fn connect_with_retry(address: &str) -> io::Result<TcpStream> {
    let mut attempts: u32 = 0;

    loop {
        match TcpStream::connect(address) {
            Ok(stream) => {
                println!(
                    "Successfully connected to UI port 9020 after {} attempts",
                    attempts
                );

                return Ok(stream);
            }
            Err(e) => {
                attempts += 1;

                if attempts >= MAX_RETRIES {
                    return Err(io::Error::new(
                        io::ErrorKind::ConnectionRefused,
                        format!("Failed to connect after {} attempts: {}", MAX_RETRIES, e),
                    ));
                }

                println!(
                    "Connection attempt {} failed, retrying in {}ms...",
                    attempts, RETRY_DELAY_MS
                );

                thread::sleep(Duration::from_millis(RETRY_DELAY_MS));
            }
        }
    }
}

fn send_rows_to_ui(result_rx: Receiver<String>) -> JoinHandle<io::Result<()>> {
    thread::spawn(move || -> io::Result<()> {
        let address: String = format!("{}:{}", "127.0.0.1", 9020);
        let mut stream: TcpStream = connect_with_retry(&address)?;

        loop {
            match result_rx.recv() {
                Ok(fila_leida) => {
                    if !fila_leida.is_empty() {
                        let current_record: String = String::new();
                        let mut records: Vec<String> = Vec::new();
                        let chars: Vec<char> = fila_leida.chars().collect();

                        clean_response(chars, current_record, &mut records);

                        for record in records {
                            let record_encrypted: Vec<u8> = encrypt_message(&record);

                            if !record.trim().is_empty() {
                                stream.write_all(&record_encrypted)?;
                                stream.write_all(b"\n")?;
                                stream.flush()?;
                            }

                            thread::sleep(Duration::from_millis(100));
                        }
                    }
                }
                Err(e) => {
                    eprintln!("Error receiving fila_leida: {:?}", e);
                    break;
                }
            }
        }
        Ok(())
    })
}

fn clean_response(chars: Vec<char>, mut current_record: String, records: &mut Vec<String>) {
    let mut i: usize = 0;

    while i < chars.len() {
        if i + 4 < chars.len()
            && chars[i].is_ascii_alphabetic()
            && chars[i + 1].is_ascii_alphabetic()
            && chars[i + 2].is_ascii_digit()
            && chars[i + 3].is_ascii_digit()
            && chars[i + 4].is_ascii_digit()
        {
            if !current_record.is_empty() {
                records.push(current_record);
            }

            current_record = String::new();
        }

        current_record.push(chars[i]);

        i += 1;
    }

    if !current_record.is_empty() {
        records.push(current_record);
    }
}

fn handle_close_connection(
    rx: Receiver<()>,
    recv_handle: JoinHandle<io::Result<()>>,
    socket_handle: JoinHandle<io::Result<()>>,
    stdin_handle: JoinHandle<io::Result<()>>,
    handle_ui: JoinHandle<io::Result<()>>,
) -> io::Result<()> {
    if let Err(e) = rx.recv() {
        println!("Canal cerrado: {:?}, continuando con cierre normal", e);
    } else {
        println!("Recibida señal de cierre");
    }
    
    let handles: [(&str, JoinHandle<io::Result<()>>); 4] = [
        ("receiver", recv_handle),
        ("socket", socket_handle),
        ("stdin", stdin_handle),
        ("UI", handle_ui),
    ];

    for (name, handle) in handles {
        if let Err(e) = handle.join().map_err(|e| {
            io::Error::new(
                io::ErrorKind::Other,
                format!("Error en {name} handler: {:?}", e),
            )
        })? {
            println!("Error en thread de {name}: {e}");
        }
    }

    println!("Conexión cerrada correctamente");

    Ok(())
}

fn manage_command_sending_from_ui(
    client: &Arc<Client>,
    listener: TcpListener,
    user: Option<String>,
    password: Option<String>,
) -> JoinHandle<io::Result<()>> {
    let send_client_socket: Arc<Client> = Arc::clone(client);

    thread::spawn(move || {
        if send_client_socket.port == 8001 {
            handle_plain_text_connections(&send_client_socket, listener, &user, &password)
        } else {
            handle_encrypted_connections(&send_client_socket, listener, &user, &password)
        }
    })
}

fn handle_plain_text_connections(
    client: &Arc<Client>,
    listener: TcpListener,
    user: &Option<String>,
    password: &Option<String>,
) -> io::Result<()> {
    for stream in listener.incoming() {
        match stream {
            Ok(stream) => {
                if let Err(e) = process_plain_text_stream(client, stream, user, password) {
                    eprintln!("Error processing stream: {}", e);
                }
            }
            Err(e) => eprintln!("Error accepting connection: {}", e),
        }
    }

    Ok(())
}

fn handle_encrypted_connections(
    client: &Arc<Client>,
    listener: TcpListener,
    user: &Option<String>,
    password: &Option<String>,
) -> io::Result<()> {
    for stream in listener.incoming() {
        match stream {
            Ok(stream) => {
                if let Err(e) = process_encrypted_stream(client, stream, user, password) {
                    eprintln!("Error processing stream: {}", e);
                }
            }
            Err(e) => eprintln!("Error accepting connection: {}", e),
        }
    }

    Ok(())
}

fn process_plain_text_stream(
    client: &Arc<Client>,
    stream: TcpStream,
    user: &Option<String>,
    password: &Option<String>,
) -> io::Result<()> {
    let mut reader: BufReader<TcpStream> = BufReader::new(stream);
    let mut query: String = String::new();

    reader.read_line(&mut query)?;

    if query.ends_with('\n') {
        query.pop();
    }

    if query.to_lowercase() == "x" {
        return Ok(());
    }

    if let Err(e) = Client::send_command(client, &query, user, password) {
        handle_send_error(client, e)?;
    }

    Ok(())
}

fn process_encrypted_stream(
    client: &Arc<Client>,
    mut stream: TcpStream,
    user: &Option<String>,
    password: &Option<String>,
) -> io::Result<()> {
    let mut buffer: [u8; 1024] = [0; 1024];

    match stream.read(&mut buffer) {
        Ok(n) if n > 0 => {
            let encrypted_data: &[u8] = &buffer[..n];
            let query: String = decrypt_message(encrypted_data);

            if query.to_lowercase() == "x" {
                return Ok(());
            }

            if let Err(e) = Client::send_command(client, &query, user, password) {
                handle_send_error(client, e)?;
            }
        }
        Ok(_) => return Ok(()),
        Err(e) => return Err(e),
    }

    Ok(())
}

fn send_user_and_pass_for_auth(
    send_client_stdin: &Arc<Client>,
    user: &Option<String>,
    password: &Option<String>,
) -> io::Result<()> {
    let mut stream: MutexGuard<'_, TcpStream> = send_client_stdin
        .stream
        .lock()
        .map_err(|e| io::Error::new(io::ErrorKind::Other, format!("Lock error: {:?}", e)))?;

    let mut body: Vec<u8> = Vec::new();

    if let Some(ref user_auth) = *user {
        let user_auth_bytes: Vec<u8> = <String as Clone>::clone(user_auth).into_bytes();

        body.extend_from_slice(&user_auth_bytes);
        body.push(b'|');
    }

    if let Some(ref password_auth) = *password {
        let password_auth_bytes: Vec<u8> = <String as Clone>::clone(password_auth).into_bytes();

        body.extend_from_slice(&password_auth_bytes);
    }

    let frame: Frame = Frame::new(OpCode::AuthResponse, body);
    let frame_str: String = frame_to_string(&frame);
    let encrypted_frame: Vec<u8> = encrypt_message(&frame_str); // Encriptar el string

    stream.write_all(&encrypted_frame)?;
    stream.flush()?;

    println!("Sent AUTH RESPONSE");

    Ok(())
}

fn verify_if_auth_is_required(
    rx_requires_auth: Receiver<bool>,
    send_client_stdin: &Arc<Client>,
    user: &Option<String>,
    password: &Option<String>,
) -> io::Result<()> {
    loop {
        match rx_requires_auth.recv() {
            Ok(true) => {
                send_user_and_pass_for_auth(send_client_stdin, user, password)?;

                break;
            }
            Ok(false) => break,
            Err(_) => {}
        }
    }

    Ok(())
}

fn manage_command_sending(
    client: Arc<Client>,
    user: Option<String>,
    password: Option<String>,
    rx_auth: Receiver<bool>,
    rx_requires_auth: Receiver<bool>,
) -> JoinHandle<io::Result<()>> {
    let send_client_stdin: Arc<Client> = Arc::clone(&client);

    let stdin_handle: JoinHandle<io::Result<()>> =
        thread::spawn(move || -> io::Result<()> {
            let stdin: io::Stdin = io::stdin();
            let mut stdin_reader: io::StdinLock<'_> = stdin.lock();

            verify_if_auth_is_required(rx_requires_auth, &send_client_stdin, &user, &password)?;

            loop {
                match rx_auth.recv() {
                    Ok(true) => break,
                    Ok(false) => {
                        println!("Could not authenticate user to the node");
                        std::process::exit(1);
                    }
                    Err(_) => {}
                }
            }

            loop {
                let input: String = read_input(&mut stdin_reader)?;

                if input.to_lowercase() == "x" {
                    break;
                }

                if let Err(e) = Client::send_command(
                    &send_client_stdin,
                    &input,
                    &user.clone(),
                    &password.clone(),
                ) {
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

    // Convertir Frame a string
    let frame_str: String = frame_to_string(&frame);
    // Encriptar el string
    let encrypted_frame: Vec<u8> = encrypt_message(&frame_str);

    let mut stream_guard: MutexGuard<'_, TcpStream> = stream
        .try_lock()
        .map_err(|e| io::Error::new(io::ErrorKind::Other, format!("Lock error: {:?}", e)))?;
    
    stream_guard.write_all(&encrypted_frame)?;
    stream_guard.flush()?;

    println!("Sent STARTUP message");

    Ok(())
}

fn send_query(
    stream: &mut TcpStream,
    query: &str,
    user: &Option<String>,
    password: &Option<String>,
) -> io::Result<()> {
    let mut body: Vec<u8> = Vec::new();

    body.extend_from_slice(&(query.len() as i32).to_be_bytes());
    body.extend_from_slice(query.as_bytes());
    body.extend_from_slice(&(0x0001u16).to_be_bytes()); // Consistencia uno
    body.push(0); // Flags

    add_user_and_password_if_existent(user, &mut body, password);

    let frame: Frame = Frame::new(OpCode::Query, body);
    let frame_str: String = frame_to_string(&frame);
    let encrypted_frame: Vec<u8> = encrypt_message(&frame_str);
    
    stream.write_all(&encrypted_frame)?;
    stream.flush()?;

    Ok(())
}

fn handle_response(
    frame: Frame,
    tx_auth: Sender<bool>,
    tx_require_auth: Sender<bool>,
) -> io::Result<String> {
    let mut row_result: String = String::new();

    match frame.opcode {
        OpCode::Error => println!("Error: {}", String::from_utf8_lossy(&frame.body[4..])),
        OpCode::Ready => {
            println!("Ready");
            check_auth(&tx_require_auth, &tx_auth)?;
        }
        OpCode::Authenticate => {
            println!("Received AUTHENTICATE");

            tx_require_auth.send(true).map_err(|e| {
                io::Error::new(
                    io::ErrorKind::Other,
                    format!("Error while sending a value: {:?}", e),
                )
            })?;
        }
        OpCode::AuthSuccess => {
            println!("Successfully authenticated");

            tx_auth.send(true).map_err(|e| {
                io::Error::new(
                    io::ErrorKind::Other,
                    format!("Error while sending a value: {:?}", e),
                )
            })?;
        }
        OpCode::Result => row_result = handle_result(&frame.body)?,
        _ => println!("Received response with opcode: {:?}", frame.opcode),
    };

    Ok(row_result)
}

fn check_auth(tx_require_auth: &Sender<bool>, tx_auth: &Sender<bool>) -> io::Result<()> {
    tx_require_auth.send(false).map_err(|e| {
        io::Error::new(
            io::ErrorKind::Other,
            format!("Error while sending a value: {:?}", e),
        )
    })?;

    tx_auth.send(true).map_err(|e| {
        io::Error::new(
            io::ErrorKind::Other,
            format!("Error while sending a value: {:?}", e),
        )
    })?;

    Ok(())
}

fn handle_result(body: &[u8]) -> io::Result<String> {
    let mut row_result: String = String::new();

    let kind: i32 = i32::from_be_bytes(
        body[0..4]
            .try_into()
            .map_err(|e| io::Error::new(io::ErrorKind::Other, format!("Slice error: {:?}", e)))?,
    );

    match kind {
        1 => println!("Resultado vacío"),
        2 => row_result = parse_rows_result(&body[4..])?,
        3 => println!("Set keyspace: {}", String::from_utf8_lossy(&body[4..])),
        4 => println!("Prepared"),
        5 => println!("Schema change"),
        6 => println!("Table created"),
        _ => println!("Tipo de resultado desconocido: {}", kind),
    };

    Ok(row_result)
}

fn parse_rows_result(body: &[u8]) -> io::Result<String> {
    let mut offset: usize = 4;

    offset += 4;

    let (columns_count, column_specs) = parse_columns(body, &mut offset)?;

    // Sumamos 4 mas al offset antes para compensar por que ahora parse_string lo aumenta una vez
    offset += 4;

    let (rows_count, row_result) = parse_rows(body, offset, column_specs)?;
    
    println!(
        "Rows result: {} columns, {} rows",
        columns_count, rows_count
    );

    Ok(row_result)
}

fn parse_rows(
    body: &[u8],
    mut offset: usize,
    column_specs: Vec<String>,
) -> io::Result<(i32, String)> {
    let mut row_result: String = String::new();

    let rows_count: i32 = i32::from_be_bytes(
        body[offset..offset + 4]
            .try_into()
            .map_err(|e| io::Error::new(io::ErrorKind::Other, format!("Slice error: {:?}", e)))?,
    );
    
    offset += 4;

    for _ in 0..rows_count {
        let mut row_values: Vec<String> = Vec::new();

        for _ in &column_specs {
            let (value, value_len) = parse_value(&body[offset..])?;

            row_values.push(value);
            offset += value_len;
        }

        println!("{}", row_values.join(", "));

        row_result.push_str(&row_values.join(", "));
    }

    Ok((rows_count, row_result))
}

fn parse_columns(body: &[u8], offset: &mut usize) -> io::Result<(i32, Vec<String>)> {
    let columns_count: i32 = i32::from_be_bytes(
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
        let error_message: &str = column_specs[0].as_str();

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
    use std::{io, sync::mpsc::channel};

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
        let result: io::Result<(String, usize)> = parse_string(&data);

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

        let (tx1, _) = channel();
        let (tx2, _) = channel();

        assert!(handle_response(frame, tx1, tx2).is_ok());
    }

    #[test]
    fn assert_columns_are_parsed_correctly() {
        let mut body: Vec<u8> = Vec::new();

        body.extend_from_slice(&[0, 0, 0, 2]);
        body.extend_from_slice(&[0, 3, b'c', b'o', b'l', 0, 3, b'v', b'a', b'l']);

        let mut offset: usize = 0;

        let result: io::Result<(i32, Vec<String>)> = parse_columns(&body, &mut offset);

        assert!(result.is_ok());

        let (count, specs) = result.unwrap();

        assert_eq!(count, 2);
        assert_eq!(specs, vec!["col", "val"]);
    }
    #[test]
    fn assert_rows_are_parsed_correctly() -> io::Result<()> {
        let mut body: Vec<u8> = Vec::new();

        body.extend_from_slice(&[0, 0, 0, 1]);
        body.extend_from_slice(&[0, 0, 0, 3, b'1', b'2', b'3']);
        body.extend_from_slice(&[0, 0, 0, 3, b'a', b'b', b'c']);

        let column_specs: Vec<String> = vec!["col1".to_string(), "col2".to_string()];

        let (result, _row): (i32, String) = match parse_rows(&body, 0, column_specs) {
            Ok((result, row)) => (result, row),
            Err(e) => return Err(e),
        };

        assert_eq!(result, 1);
        Ok(())
    }
}
