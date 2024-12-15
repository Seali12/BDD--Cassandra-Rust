//! This module defines The Native Protocol 3.0 From Cassandra.
//! It has constants, structs, and functions for handling CQL protocol frames
//! and various operation codes (OpCodes) in a binary format for database communication.
//!
const VERSION: u8 = 0x03;
const HEADER_SIZE: usize = 9;
use crate::account::Account;
use std::{
    borrow::Cow,
    io::{self, Read},
    sync::Arc,
};
/// Enum that contains the Opcode in binary format
#[derive(Debug, Clone, Copy, PartialEq)]
pub enum OpCode {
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
    AuthResponse = 0x0F,
    AuthSuccess = 0x10,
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
            0x0F => Ok(OpCode::AuthResponse),
            0x10 => Ok(OpCode::AuthSuccess),
            _ => Err(io::Error::new(io::ErrorKind::InvalidData, "Invalid OpCode")),
        }
    }
}

/// Struct represent a frame in the protocol, each frame encapsulate an ´Opcode´
/// it has the version, flags stream length and the body also.
#[derive(Debug)]
pub struct Frame {
    pub version: u8,
    pub flags: u8,
    pub stream: i16,
    pub opcode: OpCode,
    pub length: i32,
    pub body: Vec<u8>,
}

impl Frame {
    /// Creates a new instance with a specified opcode and body
    /// the rest of atributes with zero.
    pub fn new(opcode: OpCode, body: Vec<u8>) -> Self {
        Frame {
            version: VERSION,
            flags: 0,
            stream: 0,
            opcode,
            length: body.len() as i32,
            body,
        }
    }
    ///  Serializes the frame including header and body, into a byte vector.
    /// This seializatio is the one from Native Protocol 3.0 from Cassandra
    pub fn to_bytes(&self) -> Vec<u8> {
        let mut bytes = Vec::with_capacity(HEADER_SIZE + self.body.len());
        bytes.push(self.version);
        bytes.push(self.flags);
        bytes.extend_from_slice(&self.stream.to_be_bytes());
        bytes.push(self.opcode as u8);
        bytes.extend_from_slice(&self.length.to_be_bytes());
        bytes.extend_from_slice(&self.body);
        bytes
    }
    /// Reads a frame from reader, and parse the header and body according Native Protocol Cassandra
    pub fn from_reader<R: Read>(reader: &mut R) -> io::Result<Self> {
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

/// Handles authentication for a given set of accounts.
/// This function checks whether the provided `accounts` option is `None`.
pub fn handle_authentication(accounts: &Option<Arc<Vec<Account>>>) -> Frame {
    if accounts.is_none() {
        return handle_startup();
    }
    Frame::new(OpCode::Authenticate, Vec::new())
}

/// Verifies user authentication by checking provided credentials against stored accounts.
/// This function accepts an optional reference to a list of accounts and a byte array representing the
/// user's credentials.
pub fn verify_autentication(accounts: &Option<Arc<Vec<Account>>>, body: &[u8]) -> Frame {
    if let Some(accounts) = accounts {
        let user_password: Cow<'_, str> = String::from_utf8_lossy(body);

        let vec_user_password: Vec<String> =
            user_password.split('|').map(|s| s.to_string()).collect();

        let user: String = vec_user_password[0].clone();
        let password: String = vec_user_password[1].clone();
        for account in accounts.as_ref() {
            if account.matches(&user, &password) {
                println!("User {} valid", user);
                return Frame::new(OpCode::AuthSuccess, Vec::new());
            }
        }
    }
    handle_error("User invalid")
}

/// Create a frame with the Opcode Error
pub fn handle_error(message: &str) -> Frame {
    let mut body = Vec::new();
    body.extend_from_slice(&(0x0000i16).to_be_bytes()); // error code
    body.extend_from_slice(&(message.len() as i16).to_be_bytes());
    body.extend_from_slice(message.as_bytes());
    Frame::new(OpCode::Error, body)
}

/// Handle the message STARTUP that the client send when connect with any node
/// and return an Opcode Ready
pub fn handle_startup() -> Frame {
    println!("A client has connected!");
    Frame::new(OpCode::Ready, Vec::new())
}

/// Process the query result, serializing the columns and rows following the
/// Native Protocolo From Cassandra, use parse data to parse the query result
/// so it can be serialized.
pub fn process_query_result(result: &str, result_body: &mut Vec<u8>) -> Frame {
    let mut lines = result.lines();
    let headers_line = lines.next().unwrap_or("");
    let headers: Vec<&str> = headers_line.split(',').collect();

    let start_idx = headers // busco el índice después de "QUERY_RESULT"
        .iter()
        .position(|&x| x == "QUERY_RESULT")
        .map(|i| i + 1)
        .unwrap_or(0);

    let cols = headers[start_idx..].to_vec();
    let rows: Vec<Vec<&str>> = lines
        .filter(|line| !line.is_empty())
        .map(|line| line.split(',').collect())
        .collect();
    let flags: i32 = 0;
    result_body.extend_from_slice(&flags.to_be_bytes());
    result_body.extend_from_slice(&cols.len().to_be_bytes());

    for col in cols {
        result_body.extend_from_slice(&(col.len() as u16).to_be_bytes());
        result_body.extend_from_slice(col.as_bytes());
    }
    result_body.extend_from_slice(&rows.len().to_be_bytes());
    for row in rows {
        for value in row {
            result_body.extend_from_slice(&(value.len() as i32).to_be_bytes());
            result_body.extend_from_slice(value.as_bytes());
        }
    }
    Frame::new(OpCode::Result, result_body.to_vec())
}

#[cfg(test)]
mod tests {
    use super::process_query_result;
    use crate::protocols::native_protocol::OpCode;
    use std::io;

    #[test]
    fn assert_valid_opcodes() {
        assert_eq!(OpCode::try_from(0x00).unwrap(), OpCode::Error);
        assert_eq!(OpCode::try_from(0x01).unwrap(), OpCode::Startup);
        assert_eq!(OpCode::try_from(0x02).unwrap(), OpCode::Ready);
        assert_eq!(OpCode::try_from(0x03).unwrap(), OpCode::Authenticate);
        assert_eq!(OpCode::try_from(0x05).unwrap(), OpCode::Options);
        assert_eq!(OpCode::try_from(0x06).unwrap(), OpCode::Supported);
        assert_eq!(OpCode::try_from(0x07).unwrap(), OpCode::Query);
        assert_eq!(OpCode::try_from(0x08).unwrap(), OpCode::Result);
        assert_eq!(OpCode::try_from(0x09).unwrap(), OpCode::Prepare);
        assert_eq!(OpCode::try_from(0x0A).unwrap(), OpCode::Execute);
    }

    #[test]
    fn assert_invalid_opcodes() {
        let result: Result<OpCode, io::Error> = OpCode::try_from(0x04);
        assert!(result.is_err());
        let error: io::Error = result.unwrap_err();

        assert_eq!(error.kind(), io::ErrorKind::InvalidData);
        assert_eq!(error.to_string(), "Invalid OpCode");
    }

    #[test]
    fn assert_out_of_range_opcodes() {
        let result: Result<OpCode, io::Error> = OpCode::try_from(0xFF);
        assert!(result.is_err());
        let error: io::Error = result.unwrap_err();

        assert_eq!(error.kind(), io::ErrorKind::InvalidData);
        assert_eq!(error.to_string(), "Invalid OpCode");
    }

    // *** TESTEAMOS SERIALIZACION ***
    #[test]
    fn assert_serialization_from_node() {
        let mut result_body = Vec::new();
        result_body.extend_from_slice(&(2i32).to_be_bytes());
        let result = "flight_number, status, origin, destiny, date\nZZ826, landed, CHINA TOWN, San MIGUEL, 2024-10-25\n".to_string();

        let frame = process_query_result(&result, &mut result_body);
        let body: Vec<u8> = vec![
            0, 0, 0, 2, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 5, 0, 13, 102, 108, 105, 103, 104, 116,
            95, 110, 117, 109, 98, 101, 114, 0, 7, 32, 115, 116, 97, 116, 117, 115, 0, 7, 32, 111,
            114, 105, 103, 105, 110, 0, 8, 32, 100, 101, 115, 116, 105, 110, 121, 0, 5, 32, 100,
            97, 116, 101, 0, 0, 0, 0, 0, 0, 0, 1, 0, 0, 0, 5, 90, 90, 56, 50, 54, 0, 0, 0, 7, 32,
            108, 97, 110, 100, 101, 100, 0, 0, 0, 11, 32, 67, 72, 73, 78, 65, 32, 84, 79, 87, 78,
            0, 0, 0, 11, 32, 83, 97, 110, 32, 77, 73, 71, 85, 69, 76, 0, 0, 0, 11, 32, 50, 48, 50,
            52, 45, 49, 48, 45, 50, 53,
        ];

        assert_eq!(frame.body, body);
    }

    #[test]
    fn assert_serialization_from_client() {
        let mut result_body = Vec::new();
        result_body.extend_from_slice(&(2i32).to_be_bytes());
        let result = "flight_number, status, origin, destiny, date\nZZ826, landed, CHINA TOWN, San MIGUEL, 2024-10-25\n".to_string();

        let frame = process_query_result(&result, &mut result_body);
        let body: Vec<u8> = vec![
            0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 5, 0, 13, 102, 108, 105, 103, 104, 116, 95, 110, 117,
            109, 98, 101, 114, 0, 7, 32, 115, 116, 97, 116, 117, 115, 0, 7, 32, 111, 114, 105, 103,
            105, 110, 0, 8, 32, 100, 101, 115, 116, 105, 110, 121, 0, 5, 32, 100, 97, 116, 101, 0,
            0, 0, 0, 0, 0, 0, 1, 0, 0, 0, 5, 90, 90, 56, 50, 54, 0, 0, 0, 7, 32, 108, 97, 110, 100,
            101, 100, 0, 0, 0, 11, 32, 67, 72, 73, 78, 65, 32, 84, 79, 87, 78, 0, 0, 0, 11, 32, 83,
            97, 110, 32, 77, 73, 71, 85, 69, 76, 0, 0, 0, 11, 32, 50, 48, 50, 52, 45, 49, 48, 45,
            50, 53,
        ];

        assert_eq!(frame.body[4..].to_vec(), body);
    }
}
