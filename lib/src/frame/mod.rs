use std::io::{self, Read};

use crate::opcode::OpCode;

const VERSION: u8 = 0x03;
const HEADER_SIZE: usize = 9;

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