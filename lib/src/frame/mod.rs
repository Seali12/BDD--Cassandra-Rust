use std::io::{self, Read};

use crate::opcode::OpCode;

const VERSION: u8 = 0x03;
const HEADER_SIZE: usize = 9;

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
        let mut bytes: Vec<u8> = Vec::with_capacity(HEADER_SIZE + self.body.len());
        bytes.push(self.version);
        bytes.push(self.flags);

        bytes.extend_from_slice(&self.stream.to_be_bytes());
        bytes.push(self.opcode as u8);

        bytes.extend_from_slice(&self.length.to_be_bytes());
        bytes.extend_from_slice(&self.body);

        bytes
    }

    pub fn from_reader<R: Read>(reader: &mut R) -> io::Result<Self> {
        let mut header: [u8; 9] = [0u8; HEADER_SIZE];
        reader.read_exact(&mut header)?;

        let version: u8 = header[0];
        let flags: u8 = header[1];
        let stream: i16 = i16::from_be_bytes([header[2], header[3]]);
        let opcode: OpCode = OpCode::try_from(header[4])?;
        let length: i32 = i32::from_be_bytes([header[5], header[6], header[7], header[8]]);

        let mut body: Vec<u8> = vec![0u8; length as usize];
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

    pub fn handle_error(message: &str) -> Self {
        let mut body: Vec<u8> = Vec::new();

        body.extend_from_slice(&(0x0000i16).to_be_bytes()); // Error code
        body.extend_from_slice(&(message.len() as i16).to_be_bytes());
        body.extend_from_slice(message.as_bytes());

        Self::new(OpCode::Error, body)
    }

    pub fn handle_startup() -> Self {
        println!("A client has connected!");

        Self::new(OpCode::Ready, Vec::new())
    }
}

#[cfg(test)]
mod tests {
    use std::io::{Cursor, self};
    use crate::{opcode::OpCode, frame::{Frame, VERSION}};

    fn return_frame_and_error_from_reading(data: Vec<u8>) -> (Result<Frame, io::Error>, Option<io::Error>) {
        let mut cursor: Cursor<Vec<u8>> = Cursor::new(data);
    
        let result: Result<Frame, io::Error> = Frame::from_reader(&mut cursor);
    
        let error: Option<io::Error> = result.as_ref().err().map(|e| io::Error::new(e.kind(), e.to_string()));
    
        (result, error)
    }

    #[test]
    fn assert_frame_is_created_correctly() {
        let body: Vec<u8> = b"prueba".to_vec();
        let frame: Frame = Frame::new(OpCode::Query, body.clone());

        assert_eq!(frame.version, VERSION);
        assert_eq!(frame.flags, 0);
        assert_eq!(frame.stream, 0);
        assert_eq!(frame.opcode, OpCode::Query);
        assert_eq!(frame.length, body.len() as i32);
        assert_eq!(frame.body, body);
    }

    #[test]
    fn assert_frame_conversion_to_bytes_is_correct() {
        let body: Vec<u8> = b"prueba".to_vec();
        let frame: Frame = Frame::new(OpCode::Query, body.clone());

        let bytes: Vec<u8> = frame.to_bytes();
        let bytes_prueba: Vec<u8> = vec![3, 0, 0, 0, 7, 0, 0, 0, 6, 112, 114, 117, 101, 98, 97];

        println!("{:?}", bytes);

        assert_eq!(bytes, bytes_prueba);
    }

    #[test]
    fn assert_reading_for_frame_is_successful() {
        let data: Vec<u8> = vec![
            VERSION, // version
            0x00,    // flags
            0x00, 0x01, // stream (i16)
            0x02, // opcode
            0x00, 0x00, 0x00, 0x03, // length (body de 3 bytes)
            0x41, 0x42, 0x43, // body "ABC"
        ];

        let (result, error) = return_frame_and_error_from_reading(data);

        assert!(result.is_ok());
        assert!(error.is_none());

        let frame: Frame = result.unwrap();
        
        assert_eq!(frame.version, VERSION);
        assert_eq!(frame.flags, 0x00);
        assert_eq!(frame.stream, 1);
        assert_eq!(frame.opcode, OpCode::try_from(2).unwrap());
        assert_eq!(frame.length, 3);
        assert_eq!(frame.body, vec![0x41, 0x42, 0x43]);
    }

    #[test]
    fn assert_reading_for_frame_with_incomplete_header_is_not_successful() {
        // Header de menos de 9 bytes
        let data: Vec<u8> = vec![
            VERSION, 
            0x00, 
            0x00
        ];

        let (result, error) = return_frame_and_error_from_reading(data);

        assert!(result.is_err());
        assert_eq!(error.unwrap().kind(), io::ErrorKind::UnexpectedEof);
    }

    #[test]
    fn assert_reading_for_frame_with_incomplete_body_is_not_successful() {
        let data: Vec<u8> = vec![
            VERSION, 0x00, 0x00, 0x01, 0x02, // Header valido
            0x00, 0x00, 0x00, 0x05, // longitud del body de 5 bytes        
            0x41, 0x42, // body con 2 bytes en lugar de 5                  
        ];

        let (result, error) = return_frame_and_error_from_reading(data);

        assert!(result.is_err());
        assert_eq!(error.unwrap().kind(), io::ErrorKind::UnexpectedEof);
    }

    #[test]
    fn test_from_reader_invalid_opcode() {
        // Datos con un opcode inválido
        let data: Vec<u8> = vec![
            VERSION, 0x00, 0x00, 0x01, 0xFF, // header con opcode inválido
            0x00, 0x00, 0x00, 0x03,          // length
            0x41, 0x42, 0x43,                // body              
        ];

        let (result, error) = return_frame_and_error_from_reading(data);

        assert!(result.is_err());
        assert_eq!(error.unwrap().kind(), io::ErrorKind::InvalidData);
    }

    #[test]
    fn assert_error_is_returned_with_correct_frame() {
        let error_frame: Frame = Frame::handle_error("prueba");
        let mut body: Vec<u8> = Vec::new();

        body.extend_from_slice(&(0x0000i16).to_be_bytes());
        body.extend_from_slice(&("prueba".len() as i16).to_be_bytes());
        body.extend_from_slice("prueba".as_bytes());

        assert_eq!(error_frame.opcode, OpCode::Error);
        assert_eq!(error_frame.body, body);
    }

    #[test]
    fn assert_frame_is_correct_for_startup() {
        let startup_frame: Frame = Frame::handle_startup();

        assert_eq!(startup_frame.opcode, OpCode::Ready);
        assert!(startup_frame.body.is_empty());
    }
}