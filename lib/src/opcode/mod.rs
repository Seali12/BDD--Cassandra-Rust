use std::io;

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

#[cfg(test)]
mod tests {
    use std::io;

    use crate::opcode::OpCode;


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