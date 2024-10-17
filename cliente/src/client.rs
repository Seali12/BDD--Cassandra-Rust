use rand::seq::SliceRandom;
use std::convert::TryFrom;
use std::env::args;
use std::io::{self, BufRead, BufReader, Read, Write};
use std::net::TcpStream;
use std::sync::{Arc, Mutex};
use std::thread;
use std::time::Duration;

const CLIENT_ARGS: usize = 3;
const HEADER_SIZE: usize = 9;
const VERSION: u8 = 0x03;
const BASE_PORT: u16 = 8000;
const LOCALHOST: &str = "127.0.0.1";

// opcodes del proto
#[derive(Debug, Clone, Copy)]
enum OpCode {
    Error = 0x00,
    Startup = 0x01,
    Ready = 0x02,
    Authenticate = 0x03,
    Options = 0x05,
    Supported = 0x06,
    Query = 0x07,
    Result = 0x08,
    Prepare = 0x09,
    Execute = 0x0A,
}
// patter matching para cada uno de los opcode disponibles en el protocolo
impl TryFrom<u8> for OpCode {
    type Error = io::Error;

    fn try_from(value: u8) -> Result<Self, <Self as TryFrom<u8>>::Error> {
        match value {
            0x00 => Ok(OpCode::Error),
            0x01 => Ok(OpCode::Startup),
            0x02 => Ok(OpCode::Ready),
            0x03 => Ok(OpCode::Authenticate),
            0x05 => Ok(OpCode::Options),
            0x06 => Ok(OpCode::Supported),
            0x07 => Ok(OpCode::Query),
            0x08 => Ok(OpCode::Result),
            0x09 => Ok(OpCode::Prepare),
            0x0A => Ok(OpCode::Execute),
            _ => Err(io::Error::new(io::ErrorKind::InvalidData, "Invalid OpCode")),
        }
    }
}

// no lo usamos por que todavia no interpretamos valores, no hay data ni tablas aun
#[derive(Debug, Clone)]
enum Value {
    Null,
    Int(i32),
    BigInt(i64),
    Float(f32),
    Double(f64),
    Boolean(bool),
    String(String),
    Bytes(Vec<u8>),
}

#[derive(Debug)]
struct Frame {
    version: u8,
    flags: u8,
    stream: i16,
    opcode: OpCode,
    length: i32,
    body: Vec<u8>,
}

// metodos del Frame, que simula un frame del protocolo native
impl Frame {
    fn new(opcode: OpCode, body: Vec<u8>) -> Self {
        Frame {
            version: VERSION,
            flags: 1,  // o 2
            stream: 2, // harcodeado (preguntar??)
            opcode,
            length: body.len() as i32,
            body,
        }
    }
    // conversion a bytes de los valores
    fn to_bytes(&self) -> Vec<u8> {
        let mut bytes = Vec::with_capacity(HEADER_SIZE + self.body.len());
        bytes.push(self.version);
        bytes.push(self.flags);
        bytes.extend_from_slice(&self.stream.to_be_bytes());
        bytes.push(self.opcode as u8);
        bytes.extend_from_slice(&self.length.to_be_bytes());
        bytes.extend_from_slice(&self.body);
        bytes
    }
    // aca leemos e interpretamos
    fn from_reader<R: Read>(reader: &mut R) -> io::Result<Self> {
        let mut header = [0u8; HEADER_SIZE];
        reader.read_exact(&mut header)?;

        let version = header[0];
        let flags = header[1];
        let stream = i16::from_be_bytes([header[2], header[3]]);
        let opcode = OpCode::try_from(header[4])?;
        let length = i32::from_be_bytes([header[5], header[6], header[7], header[8]]);

        let mut body = vec![0u8; length as usize];
        reader.read_exact(&mut body)?;

        Ok(Frame {
            version,
            flags,
            stream,
            opcode,
            length,
            body,
        })
    }
}

struct Client {
    stream: Mutex<TcpStream>,
    reader: Mutex<BufReader<TcpStream>>,
    current_node: Mutex<u16>,
    available_nodes: Vec<u16>,
}

impl Client {
    fn new(port: u16) -> io::Result<Arc<Self>> {
        let address = format!("{}:{}", LOCALHOST, port);
        let stream = TcpStream::connect(address)?;
        let reader = BufReader::new(stream.try_clone()?);
        let current_node = port - BASE_PORT;
        let available_nodes = vec![1, 2, 3, 4];

        Ok(Arc::new(Client {
            stream: Mutex::new(stream),
            reader: Mutex::new(reader),
            current_node: Mutex::new(current_node),
            available_nodes,
        }))
    }

    fn reconnect(&self) -> io::Result<()> {
        let mut rng = rand::thread_rng();
        let mut reconnected = false;

        while !reconnected {
            let mut nodes = self.available_nodes.clone();
            nodes.shuffle(&mut rng);

            for &node in &nodes {
                if node != *self.current_node.lock().unwrap() {
                    let port = BASE_PORT + node;
                    let address = format!("{}:{}", LOCALHOST, port);
                    match TcpStream::connect_timeout(
                        &address.parse().unwrap(),
                        Duration::from_secs(5),
                    ) {
                        Ok(new_stream) => {
                            println!("Reconnected to node: {} (port {})", node, port);
                            let mut stream = self.stream.lock().unwrap();
                            *stream = new_stream;
                            let mut reader = self.reader.lock().unwrap();
                            *reader = BufReader::new(stream.try_clone()?);
                            *self.current_node.lock().unwrap() = node;
                            reconnected = true;
                            break;
                        }
                        Err(_) => continue,
                    }
                }
            }

            if !reconnected {
                println!("No available nodes. Retrying in 2 seconds...");
                thread::sleep(Duration::from_secs(2));
            }
        }

        send_startup(&mut self.stream.lock().unwrap())
    }

    fn handle_connection_error(&self) -> io::Result<()> {
        println!("Connection lost. Attempting to reconnect...");
        self.reconnect()
    }
}

fn main() -> Result<(), Box<dyn std::error::Error>> {
    let argv: Vec<String> = args().collect();
    if argv.len() != CLIENT_ARGS {
        println!("Invalid number of arguments");
        println!("{:?} <host> <port>", argv[0]);
        return Err("Invalid arguments".into());
    }

    let port = argv[2].parse::<u16>().map_err(|_| "Invalid port")?;
    client_run(port)?;
    Ok(())
}

fn client_run(port: u16) -> io::Result<()> {
    let client = Client::new(port)?;
    println!("Connected to server at {}:{}", LOCALHOST, port);

    send_startup(&mut client.stream.lock().unwrap())?;

    let (tx, rx) = std::sync::mpsc::channel();

    let recv_client = Arc::clone(&client);
    let recv_handle = thread::spawn(move || -> io::Result<()> {
        loop {
            let mut reader = recv_client.reader.lock().unwrap();
            match Frame::from_reader(&mut *reader) {
                Ok(frame) => handle_response(frame),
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
        tx.send(()).unwrap();
        Ok(())
    });

    let send_client = Arc::clone(&client);
    let send_handle = thread::spawn(move || -> io::Result<()> {
        let stdin = io::stdin();
        let mut stdin_reader = stdin.lock();
        let mut input = String::new();

        loop {
            input.clear();
            if stdin_reader.read_line(&mut input)? == 0 {
                break;
            }
            let input = input.trim();
            if input == "x" {
                break;
            }
            let mut stream = send_client.stream.lock().unwrap();
            if let Err(e) = send_query(&mut stream, input) {
                if e.kind() == io::ErrorKind::BrokenPipe
                    || e.kind() == io::ErrorKind::ConnectionReset
                {
                    drop(stream); // Release the lock before calling handle_connection_error
                    if let Err(reconnect_err) = send_client.handle_connection_error() {
                        eprintln!("Failed to reconnect: {}", reconnect_err);
                        break;
                    }
                } else {
                    eprintln!("Error sending query: {}", e);
                    break;
                }
            }
        }
        Ok(())
    });

    rx.recv().unwrap();

    if let Err(e) = recv_handle.join().unwrap() {
        eprintln!("Error in receive thread: {}", e);
    }
    if let Err(e) = send_handle.join().unwrap() {
        eprintln!("Error in send thread: {}", e);
    }

    println!("Connection closed");
    Ok(())
}

// envi el startup arbitrariamente cando se inicia una conexion
fn send_startup(stream: &mut TcpStream) -> io::Result<()> {
    let mut body = Vec::new();
    body.extend_from_slice(&(1u16).to_be_bytes());
    let key = "CQL_VERSION";
    body.extend_from_slice(&(key.len() as u16).to_be_bytes());
    body.extend_from_slice(key.as_bytes());
    let value = "3.0.0";
    body.extend_from_slice(&(value.len() as u16).to_be_bytes());
    body.extend_from_slice(value.as_bytes());

    let frame = Frame::new(OpCode::Startup, body);
    stream.write_all(&frame.to_bytes())?;
    stream.flush()?;

    println!("Sent STARTUP message");
    Ok(())
}

fn send_query(stream: &mut TcpStream, query: &str) -> io::Result<()> {
    let mut body = Vec::new();
    body.extend_from_slice(&(query.len() as i32).to_be_bytes());
    body.extend_from_slice(query.as_bytes());
    body.extend_from_slice(&(0x0001u16).to_be_bytes()); //  consistencia uno
    body.push(0); // flags

    let frame = Frame::new(OpCode::Query, body);
    stream.write_all(&frame.to_bytes())?;
    stream.flush()?;

    println!("Sent QUERY: {}", query);
    Ok(())
}

fn handle_response(frame: Frame) {
    match frame.opcode {
        OpCode::Error => println!("Error: {}", String::from_utf8_lossy(&frame.body[4..])),
        OpCode::Ready => println!("Ready"),
        OpCode::Result => {
            // println!("{:?}", frame);
            handle_result(&frame.body);
        }
        _ => println!("Received response with opcode: {:?}", frame.opcode),
    }
}

fn handle_result(body: &[u8]) {
    let kind = i32::from_be_bytes(body[0..4].try_into().unwrap());
    match kind {
        1 => println!("Resultado vacío"),
        2 => parse_rows_result(&body[4..]),
        3 => println!("Set keyspace: {}", String::from_utf8_lossy(&body[4..])),
        4 => println!("Prepared"),
        5 => println!("Schema change"),
        _ => println!("Tipo de resultado desconocido: {}", kind),
    }
}

use std::convert::TryInto;
fn parse_rows_result(body: &[u8]) {
    let mut offset = 4;
    offset += 4;

    // Parse column count
    let columns_count = i32::from_be_bytes(body[offset..offset + 4].try_into().unwrap());
    offset += 4;

    // Parse column specifications
    let mut column_specs: Vec<String> = Vec::new();
    for _ in 0..columns_count {
        let (col_name, col_name_len) = parse_string(&body[offset..]);
        offset += col_name_len;
        column_specs.push(col_name);
    }
    println!("{}", column_specs.join(", "));

    // Sumamos 4 mas al offset antes para compensar por que ahora parse_string lo aumenta una vez
    offset += 4;
    // Parse and print rows
    let rows_count = i32::from_be_bytes(body[offset..offset + 4].try_into().unwrap());
    offset += 4;

    for _ in 0..rows_count {
        let mut row_values = Vec::new();
        for _ in &column_specs {
            let (value, value_len) = parse_value(&body[offset..]);
            row_values.push(value);
            offset += value_len;
        }
        println!("{}", row_values.join(", "));
    }

    println!(
        "Rows result: {} columns, {} rows",
        columns_count, rows_count
    );
}

fn parse_string(data: &[u8]) -> (String, usize) {
    let len = u16::from_be_bytes(data[0..2].try_into().unwrap()) as usize;
    let string = String::from_utf8_lossy(&data[2..2 + len]).to_string();
    (string, 2 + len)
}

fn parse_value(data: &[u8]) -> (String, usize) {
    let len = i32::from_be_bytes(data[0..4].try_into().unwrap()) as usize;
    if len == 0xFFFFFFFF {
        return ("NULL".to_string(), 4);
    }
    let value = String::from_utf8_lossy(&data[4..4 + len]).to_string();
    (value, 4 + len)
}
