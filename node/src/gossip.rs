/* 
Pasos a seguir del nodo cuando hace gossip
1-primer nodo agarra el de abajo y le da la info
2-ese nodo y el primero comparten la info con el de la izq
3-todos los nodos que tienen info se la comparten a los q no tienen

cada nodo inicializa el gossip cada segundo
elige entre 1 o 3 nodos para pasar info
el seed node tiene mas chances de se elegidos
no se trackea la prioridad de los nodos
todos los nodos son similares

Nodo tiene la estrucutr Endpoint State que contiene
-Hearbeat State: 1-Gneration que seria cuadno el nodo fue integrado?
                    2- version del nodo (se aumenta cada seg), seria la version de los datos
Application State: guarda la metada del nodo, esto es lo q se gossipea
Status: NORMAL-Boootstrap (el nodod se esta encendiendo)-LEFT/leaving (descomunicado)
-REmoving/remove (muerto no se puede acceder)

nodo envia el EP (direccion ip del nodo) :128.0.0.1
HB(heartbet) sellosDeTiempo:version= 100:20
LOAD: 
el nodo que lo recibe (recibel el syn compuerot por Endpoiunt:Generation:Version)
se fija que el contenga los dos primeros, si lo tiene piola y compara el HB, si la version final es mayor
lo actualiza, sino envia un ACK, con los datos que tiene mas nuevos
el nodo, actualiza lo que tenia mal y envia devuelta la actualizacion



Ejecutar cargo run 1
Ejecutar cargo run 2

*/
use std::env::args;
use std::io::{self, Read, Write};
use std::net::{TcpListener, TcpStream};
use std::thread;
use std::convert::TryFrom;
use std::sync::mpsc;

const VERSION: u8 = 0x03;
const HEADER_SIZE: usize = 9;

// a priori queda asi, a futuro hay que implementar una estrcutura en comun con el cliente, por que sino estaria todo repetido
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

// a priori queda asi, a futuro hay que implementar una estrcutura en comun con el cliente
#[derive(Debug)]
struct Frame {
    version: u8,
    flags: u8,
    stream: i16,
    opcode: OpCode,
    length: i32,
    body: Vec<u8>,
}

impl Frame {
    fn new(opcode: OpCode, body: Vec<u8>) -> Self {
        Frame {
            version: VERSION,
            flags: 0,
            stream: 0,
            opcode,
            length: body.len() as i32,
            body,
        }
    }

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
    let (tx, rx) = mpsc::channel();
    let mut send_stream = stream.try_clone()?;

    let recv_handle = thread::spawn(move || -> io::Result<()> {
        loop {
            match Frame::from_reader(&mut stream) {
                Ok(frame) => {
                    print_message(&frame);
                    let response = handle_frame(frame); // manejamos el frame que nos manda el server
                    tx.send(response).unwrap();

                }
                Err(e) if e.kind() == io::ErrorKind::UnexpectedEof => {
                    println!("Cliente desconectado");
                    break;
                }
                Err(e) => {
                    eprintln!("Error al leer el frame: {}", e);
                    break;
                }
            }
        }
        Ok(())
    });

    let send_handle = thread::spawn(move || -> io::Result<()> {
        for response in rx {
            send_stream.write_all(&response.to_bytes())?;
            send_stream.flush()?;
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

//printeo formateado de la respuesta
fn print_message(frame: &Frame) {
    println!("Cliente envió:");
    println!("  OpCode: {:?}", frame.opcode);
    println!("  Longitud: {}", frame.length);
    println!("  Cuerpo: {:?}", String::from_utf8_lossy(&frame.body));
}

// si es startup o si es una query maneja el body
fn handle_frame(frame: Frame) -> Frame {
    match frame.opcode {
        OpCode::Startup => handle_startup(),
        OpCode::Query => handle_query(&frame.body),
        _ => handle_error("Operación no soportada"),
    }
}

//se llama una vez aliniciar la conexioon
fn handle_startup() -> Frame {
    Frame::new(OpCode::Ready, Vec::new())
}

// aca manejamos la query, esto es para que cree el frame y el cliente del otro lado pueda interpretar de que kind es
// hasta ahora no hay data para mostrar
fn handle_query(body: &[u8]) -> Frame {
    if body.len() < 4 {
        return handle_error("Query inválida");
    }
    
    let query_length = i32::from_be_bytes([body[0], body[1], body[2], body[3]]) as usize;
    if body.len() < 4 + query_length {
        return handle_error("Query incompleta");
    }
    
    let query = String::from_utf8_lossy(&body[4..4+query_length]).to_string();
    println!("Query recibida: {}", query);
    
    let lower_query = query.to_lowercase();
    
    if lower_query.starts_with("use ") {
        // entra al kind = 3 del cliente. Probar con USE TABLA por ej.  
        let keyspace = query[4..].trim().to_string();
        let mut result_body = Vec::new();
        result_body.extend_from_slice(&(3i32).to_be_bytes());
        result_body.extend_from_slice(keyspace.as_bytes());
        return Frame::new(OpCode::Result, result_body);
    } else if lower_query.starts_with("select ") {
        // para el result de kind dos, muestra columnas 0 y rows 0 por que no hay tabla
        let mut result_body = Vec::new();
        result_body.extend_from_slice(&(2i32).to_be_bytes()); // kind = 2
        result_body.extend_from_slice(&(0i32).to_be_bytes()); // flags
        result_body.extend_from_slice(&(0i32).to_be_bytes()); // column_count
        result_body.extend_from_slice(&(0i32).to_be_bytes()); // row_count
        return Frame::new(OpCode::Result, result_body);
    } else if lower_query.starts_with("insert ") || lower_query.starts_with("update ") || lower_query.starts_with("delete ") {
        // entra al kind = 1 del cliente. Probar con INSERT TABLA por ej.  
        let mut result_body: Vec<u8> = Vec::new();
        result_body.extend_from_slice(&(1i32).to_be_bytes()); // kind = 1 (Void)
        return Frame::new(OpCode::Result, result_body);
    } else if lower_query.starts_with("create ") || lower_query.starts_with("alter ") || lower_query.starts_with("drop ") {
        // esto es para ver si toma bien el kind 5. Probar con CREATE/ALTER o DROP. modifia scheme pero aun no esta la logica
        let mut result_body = Vec::new();
        result_body.extend_from_slice(&(5i32).to_be_bytes()); // kind = 5 
        // no hacemos nada solo lo mandamos
        result_body.extend_from_slice(b"SCHEMA_CHANGE");
        return Frame::new(OpCode::Result, result_body);
    } else {
        // si llega algo que no tiene kind error
        return handle_error("Consulta no soportada");
    }
}

fn handle_error(message: &str) -> Frame {
    let mut body = Vec::new();
    body.extend_from_slice(&(0x0000i16).to_be_bytes()); // error code
    body.extend_from_slice(&(message.len() as i16).to_be_bytes());
    body.extend_from_slice(message.as_bytes());
    Frame::new(OpCode::Error, body)
}













