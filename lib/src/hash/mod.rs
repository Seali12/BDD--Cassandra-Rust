//! This module processes values from the `WHERE` clause of a query,
//! hashes values based on specific fields origin/date or destination/date
//! and maps these hashed values to node IDs
use murmur3::murmur3_32;

use std::io::{self, Cursor};

const CANTIDAD_NODOS: usize = 8;

// *** FUNCIONES HASHING ***
/// Return the value of the node who has the value hash
pub fn hashing(value: String) -> usize {
    let id_data: usize = return_id_with_data(value);
    id_data
}

fn return_id_with_data(value: String) -> usize {
    let hashed_value: usize = hash_key(&value).expect("Problem with hash");

    (hashed_value % CANTIDAD_NODOS) + 1
}

/// Hash the value using the create murmur3
/// the key generated represents the id of a node
pub fn hash_key(key: &str) -> io::Result<usize> {
    let mut buffer: Cursor<&[u8]> = Cursor::new(key.as_bytes());

    let hash: u32 = murmur3_32(&mut buffer, 0).map_err(|e| {
        io::Error::new(
            io::ErrorKind::Other,
            format!("Error hashing value: {:?}", e),
        )
    })?;
    
    Ok(hash as usize)
}

#[cfg(test)]
mod tests {
    use std::io;

    use crate::hash::hash_key;

    #[test]
    fn assert_hashing_gives_correct_and_valid_value() {
        let key: &str = "test";
        let result: io::Result<usize> = hash_key(key);

        assert!(result.is_ok());

        let hashed_value: usize = result.unwrap();

        assert_eq!(hashed_value.to_string().len(), 10);
        assert_eq!(hashed_value, 3127628307_usize);
    }
}
