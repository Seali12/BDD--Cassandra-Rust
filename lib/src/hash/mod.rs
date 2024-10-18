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