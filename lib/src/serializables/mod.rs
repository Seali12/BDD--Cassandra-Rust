use std::{fmt::Display, fs, io, str::Lines};

#[derive(Debug)]
pub enum DeserializationError {
    InvalidData,
    MissingField,
}

impl Display for DeserializationError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            DeserializationError::InvalidData => write!(f, "Invalid Data"),
            DeserializationError::MissingField => write!(f, "Missing Field"),
        }
    }
}

pub trait Serializable {
    fn serialize(&self) -> Vec<u8>;

    fn deserialize(data: &[u8]) -> Result<Self, DeserializationError>
    where
        Self: Sized;
}

/// Takes the path to a file name, with serializable content, deserializes it,
/// and returns its content
pub fn load_serializable<T: Serializable>(path: &str) -> Result<T, io::Error> {
    let data: Vec<u8> = fs::read(path)?;

    T::deserialize(&data)
        .map_err(|_| io::Error::new(io::ErrorKind::InvalidData, "Error deserializing data"))
}

// Each element is a csv line
impl<T: Serializable> Serializable for Vec<T> {
    fn serialize(&self) -> Vec<u8> {
        let mut data: Vec<u8> = Vec::new();

        for element in self {
            data.extend(element.serialize());
            data.push(b'\n');
        }

        data
    }

    /// Takes a bytes set, converts it to a string, takes each line in
    /// csv format, deserializes the line getting a generic element, and
    /// adds that element to a vector
    fn deserialize(data: &[u8]) -> Result<Self, DeserializationError>
    where
        Self: Sized,
    {
        let text: String =
            String::from_utf8(data.to_vec()).map_err(|_| DeserializationError::InvalidData)?;

        let lines: Lines<'_> = text.lines();

        let mut result: Vec<T> = Vec::new();

        for line in lines {
            if line.trim().is_empty() {
                continue;
            }

            let bytes: &[u8] = line.as_bytes();
            let element: T = T::deserialize(bytes)?;

            result.push(element);
        }

        Ok(result)
    }
}
