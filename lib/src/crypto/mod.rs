//! Module for managing encryption and decryption of messages and frames

use crate::protocols::native_protocol::{Frame, OpCode};
use aes::cipher::{BlockDecrypt, BlockEncrypt, KeyInit};
use aes::{cipher::generic_array::GenericArray, Aes128};
use std::default;
use std::io::{self, Error, Write};
use std::net::TcpStream;
type FrameParts = (u8, u8, i16, OpCode, i32, Vec<u8>);

fn get_fixed_key() -> [u8; 16] {
    let key = "encriptacionkey1"; // Clave fija
    let mut key_bytes = [0u8; 16];
    key_bytes.copy_from_slice(key.as_bytes());
    key_bytes
}

/// Encrypts a message using AES-128 block cipher with fixed key and padding.
pub fn encrypt_message(message: &str) -> Vec<u8> {
    let key = get_fixed_key(); // Generar la clave fija
    let cipher = Aes128::new(GenericArray::from_slice(&key));
    let mut buffer = message.as_bytes().to_vec();
    // que el tamaño sea múltiplo de 16 bytes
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

/// Decrypts AES-128 encrypted data and removes padding to recover original message.
pub fn decrypt_message(encrypted_data: &[u8]) -> String {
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

fn bytes_to_hex(bytes: &[u8]) -> String {
    bytes
        .iter()
        .fold(String::with_capacity(bytes.len() * 2), |mut acc, b| {
            use std::fmt::Write;
            write!(acc, "{:02x}", b).unwrap_or(());
            acc
        })
}

fn hex_to_bytes(hex: &str) -> io::Result<Vec<u8>> {
    let mut bytes = Vec::new();
    for i in (0..hex.len()).step_by(2) {
        if i + 2 > hex.len() {
            break;
        }
        let byte = u8::from_str_radix(&hex[i..i + 2], 16)
            .map_err(|e| io::Error::new(io::ErrorKind::InvalidData, e))?;
        bytes.push(byte);
    }
    Ok(bytes)
}

/// Converts a Frame structure to string format for transmission.
pub fn frame_to_string(frame: &Frame) -> String {
    format!(
        "FRAME|{}|{}|{}|{:?}|{}|{}",
        frame.version,
        frame.flags,
        frame.stream,
        frame.opcode,
        frame.length,
        bytes_to_hex(&frame.body)
    )
}

/// Parses a string representation back into a Frame structure. Used in protocol communication.
pub fn string_to_frame(frame_str: &str) -> io::Result<Frame> {
    let parts: Vec<&str> = frame_str.split('|').collect();
    if parts.len() != 7 || parts[0] != "FRAME" {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            "Invalid frame string format",
        ));
    }

    let (version, flags, stream, opcode, length, body) = frame_parts(parts)?;
    Ok(Frame {
        version,
        flags,
        stream,
        opcode,
        length,
        body,
    })
}

fn frame_parts(parts: Vec<&str>) -> Result<FrameParts, Error> {
    let version = parts[1]
        .parse()
        .map_err(|e| io::Error::new(io::ErrorKind::InvalidData, e))?;
    let flags = parts[2]
        .parse()
        .map_err(|e| io::Error::new(io::ErrorKind::InvalidData, e))?;
    let stream = parts[3]
        .parse()
        .map_err(|e| io::Error::new(io::ErrorKind::InvalidData, e))?;
    let opcode = match parts[4] {
        "Startup" => OpCode::Startup,
        "Ready" => OpCode::Ready,
        "Error" => OpCode::Error,
        "Result" => OpCode::Result,
        "Query" => OpCode::Query,
        "AuthSuccess" => OpCode::AuthSuccess,
        "AuthResponse" => OpCode::AuthResponse,
        "Authenticate" => OpCode::Authenticate,
        _ => return Err(io::Error::new(io::ErrorKind::InvalidData, "Invalid opcode")),
    };
    let length = parts[5]
        .parse()
        .map_err(|e| io::Error::new(io::ErrorKind::InvalidData, e))?;
    let body = hex_to_bytes(parts[6])?;
    Ok((version, flags, stream, opcode, length, body))
}

/// Converts frame to string, encrypts it and sends through TCP stream. Used for secure communication.
pub fn send_encrypted_data(frame: Frame, stream: &mut TcpStream) -> Result<(), Error> {
    let frame_str = frame_to_string(&frame);
    let encrypted_data = encrypt_message(&frame_str);
    match stream.write_all(&encrypted_data) {
        Ok(_) => println!("Respuesta enviada correctamente"),
        Err(e) => println!("Error enviando respuesta: {:?}", e),
    }
    Ok(())
}
