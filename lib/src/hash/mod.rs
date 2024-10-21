use murmur3::murmur3_32;
use std::io::{self, Cursor};
const CANTIDAD_NODOS: usize = 8;
// *** FUNCIONES HASHING ***

pub fn hashing(value: String) -> usize {
    let id_data: usize = return_id_with_data(value /*, token_ranges*/);
    id_data
}

fn return_id_with_data(
    value: String, /*, token_ranges: &Arc<Mutex<HashMap<String, Vec<(String, String)>>>>*/
) -> usize {
    let hashed_value: usize = hash_key(&value).expect("Problem with hash");

    (hashed_value % CANTIDAD_NODOS) + 1
}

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
        let result: Result<usize, io::Error> = hash_key(key);

        assert!(result.is_ok());

        let hashed_value: usize = result.unwrap();

        assert_eq!(hashed_value.to_string().len(), 10);
        assert_eq!(hashed_value, 3127628307_usize);
    }
}
