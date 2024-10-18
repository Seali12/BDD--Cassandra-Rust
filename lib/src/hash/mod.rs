use murmur3::murmur3_32;
use std::io::{self, Cursor};

pub fn hash_key(key: &str) -> io::Result<usize> {
    let mut buffer: Cursor<&[u8]> = Cursor::new(key.as_bytes());

    let hash: u32 = murmur3_32(&mut buffer, 0).map_err(|e| {
        io::Error::new(
            io::ErrorKind::Other,
            format!("Error hashing value: {:?}", e),
        )
    })?;

    println!("VALOR DEL HASH {}", hash);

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