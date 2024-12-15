//! This module contains the Record struct and functions to parse and load records from a csv data input.
use std::collections::HashMap;
use std::io::{self, Error, ErrorKind};

/// Represents a record containing a set of values and the timestamp of its last update.
/// This structure is used to store values associated with a record and the timestamp when the record was last updated.
#[derive(Debug, Clone)]
pub struct Record {
    pub values: Vec<String>,
    pub last_updated: u64,
}

/// Parses the input data string and loads records into a provided HashMap.
/// This function processes a CSV-like data input, cleans it up, and extracts relevant records into a HashMap. The function
/// looks for a column named `QUERY_RESULT` to start extracting headers and
/// then processes the remaining data to identify key columns and timestamps.
pub fn parse_records(data: &str, records: &mut HashMap<String, Record>) -> io::Result<()> {
    println!("DATA QUE LE LLEGA A PARSE: {}", data);
    let lines: Vec<&str> = data.lines().collect();
    if lines.is_empty() {
        return Ok(());
    }

    let header_line: &str = lines[0];
    let header_parts: Vec<&str> = header_line.split(',').collect();
    let headers_start = header_parts
        .iter()
        .position(|&h| h == "QUERY_RESULT")
        .map(|pos| pos + 1)
        .unwrap_or(0);
    let headers: Vec<&str> = header_parts[headers_start..].to_vec();

    let key_indices = get_key_indices(&headers)?;
    let timestamp_idx = headers
        .iter()
        .position(|&h| h == "last_updated")
        .ok_or_else(|| Error::new(ErrorKind::Other, "No timestamp column found"))?;

    let mut cleaned_lines = Vec::new();
    cleaned_lines.push(lines[0]); // agregamos el header
    for line in lines.iter().skip(1) {
        for part in line.split('\0') {
            let trimmed = part.trim();
            if !trimmed.is_empty() && trimmed.contains(',') {
                cleaned_lines.push(trimmed);
            }
        }
    }
    load_rec(cleaned_lines, headers, key_indices, timestamp_idx, records);
    Ok(())
}

fn get_key_indices(headers: &[&str]) -> io::Result<Vec<usize>> {
    let mut indices = Vec::new();
    println!("HEADERS PARA INDICES: {:?}", headers);
    for (idx, &header) in headers.iter().enumerate() {
        match header {
            "last_updated" => indices.push(idx),
            _ => continue,
        }
    }
    println!("valor indice {:?}", indices);
    if indices.len() != 1 {
        return Err(Error::new(
            ErrorKind::Other,
            format!("Missing required columns. Found indices: {:?}", indices),
        ));
    }
    Ok(indices)
}

fn load_rec(
    lines: Vec<&str>,
    headers: Vec<&str>,
    key_indices: Vec<usize>,
    timestamp_idx: usize,
    records: &mut HashMap<String, Record>,
) {
    for line in lines.iter().skip(1) {
        let values: Vec<&str> = line.split(',').collect();
        if values.len() != headers.len() {
            continue;
        }

        let key = build_key(&values, &key_indices);
        let timestamp = values[timestamp_idx].parse::<u64>().unwrap_or_default();
        records.insert(
            key,
            Record {
                values: values.iter().map(|&s| s.to_string()).collect(),
                last_updated: timestamp,
            },
        );
    }
}

fn build_key(values: &[&str], key_indices: &[usize]) -> String {
    let mut key_parts = Vec::new();
    for &idx in key_indices {
        if let Some(value) = values.get(idx) {
            key_parts.push(*value);
        }
    }
    key_parts.join("/")
}
