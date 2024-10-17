use crypto::blake2b::Blake2b;
use crypto::digest::Digest;
use std::io::Cursor;

use murmur3::murmur3_32;
use crate::consistency;
//use std::io::Cursor;

const DIGITS_HASH: usize = 4;
const CANTIDAD_NODOS: usize = 4;
const BASE: u32 = 36;

/*
pub fn hash_key(key: &str) -> String {
    let mut hasher = Cursor::new(key.as_bytes());
    let mut hasher: Blake2b = Blake2b::new(DIGITS_HASH / 2);
    hasher.input_str(key);
    hasher.result_str()
}
*/



pub fn hash_key(key: &str) -> String {
    
    let mut buffer = Cursor::new(key.as_bytes());
        
    // let hash = murmur3_32(&mut buffer, 0).unwrap();
    // println!("VALOR DEL HASH {}",hash);
    // println!("El valor va a caer en el nodo: {:?}", (hash % 8)+ 1);

    // hash.to_string()
    
    let hash = murmur3_32(&mut buffer, 0).unwrap();
    println!("VALOR DEL HASH {}",hash);
    println!("El valor va a caer en el nodo: {:?}", (hash % 8) + 1);

    hash.to_string()
}





fn number_to_string(mut n: usize) -> String {
    let mut s: String = String::new();

    while n > 0 {
        let digit: usize = n % BASE as usize;
        let char: char = if digit < 10 {
            (b'0' + digit as u8) as char
        } else {
            (b'a' + (digit - 10) as u8) as char
        };
        s.push(char);
        n /= BASE as usize;
    }

    while s.len() < DIGITS_HASH {
        s.push('0');
    }

    s.chars().rev().collect()
}

pub fn partition_range(number_of_partitions: usize) -> Vec<(String, String)> {
    let start: usize = usize::from_str_radix(&"0".repeat(DIGITS_HASH), BASE).unwrap_or(0);
    let end: usize = usize::from_str_radix(&"z".repeat(DIGITS_HASH), BASE).unwrap_or(0);
    
    let total_values: usize = end - start;
    let step: usize = total_values / number_of_partitions;
    
    let mut partitions: Vec<(String, String)> = Vec::new();

    for i in 0..number_of_partitions {
        let start_index: usize = start + (i * step);
        let end_index: usize = if i == number_of_partitions - 1 {
            total_values + start
        } else {
            start + ((i + 1) * step)
        };

        let start_string: String = number_to_string(start_index);
        let end_string: String = number_to_string(end_index);

        partitions.push((start_string, end_string));
    }
    
    partitions
}

pub fn verify_data_in_node(partitions: Vec<(String, String)>, hashed_value: &str) {
    for (i, partition) in partitions.iter().enumerate() {
        if hashed_value.to_string() >= partition.0 && hashed_value.to_string() <= partition.1 {
            let node_number: usize = if (i + 1) % CANTIDAD_NODOS == 0 {
                CANTIDAD_NODOS
            } else {
                (i + 1) % CANTIDAD_NODOS
            };

            println!("El valor {} está en el nodo numero {} en la posicion {}", hashed_value, node_number, i);
        }
    }
}

fn main() {
    let hashed_value: &str = &consistency::hash_key("revolver");

    let partitions: Vec<(String, String)> = consistency::partition_range(24);
    
    println!("{:?}", partitions);

    consistency::verify_data_in_node(partitions, hashed_value);

    let more_partitions: Vec<(String, String)> = consistency::partition_range(40);

    println!("\n{:?}", more_partitions);

    consistency::verify_data_in_node(more_partitions, hashed_value);

    let less_partitions: Vec<(String, String)> = consistency::partition_range(10);

    println!("\n{:?}", less_partitions);

    consistency::verify_data_in_node(less_partitions, hashed_value);
}