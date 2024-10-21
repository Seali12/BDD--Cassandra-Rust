const VERSION: u8 = 0x03;
const HEADER_SIZE: usize = 9;

use crate::cql::parser::parse_data;
use std::io::{self, Read};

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

#[derive(Debug)]
pub struct Frame {
    version: u8,
    flags: u8,
    stream: i16,
    pub opcode: OpCode,
    length: i32,
    pub body: Vec<u8>,
}

impl Frame {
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

pub fn handle_error(message: &str) -> Frame {
    let mut body = Vec::new();
    body.extend_from_slice(&(0x0000i16).to_be_bytes()); // error code
    body.extend_from_slice(&(message.len() as i16).to_be_bytes());
    body.extend_from_slice(message.as_bytes());
    Frame::new(OpCode::Error, body)
}

pub fn handle_startup() -> Frame {
    println!("A client has connected!");
    Frame::new(OpCode::Ready, Vec::new())
}

// serailizacion native protocol
pub fn process_query_result(result: String, result_body: &mut Vec<u8>) -> Frame {
    let (cols, rows) = parse_data(&result);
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
    use std::io;

    use crate::protocols::native_protocol::OpCode;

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
}
