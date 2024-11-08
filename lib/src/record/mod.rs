use std::collections::HashMap;
use std::io::{self, Error, ErrorKind};

#[derive(Debug)]
pub struct Record {
    pub values: Vec<String>,
    pub last_updated: u64,
}

pub fn parse_records(data: &str) -> io::Result<HashMap<String, Record>> {
    let mut records = HashMap::new();
    let lines: Vec<&str> = data.lines().collect();
    if lines.is_empty() {
        return Ok(records);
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

    load_rec(lines, headers, key_indices, timestamp_idx, &mut records);
    Ok(records)
}

fn get_key_indices(headers: &[&str]) -> io::Result<Vec<usize>> {
    let mut indices = Vec::new();

    for (idx, &header) in headers.iter().enumerate() {
        match header {
            "origin" | "date" | "flight_number" => indices.push(idx),
            _ => continue,
        }
    }
    if indices.len() != 3 {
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
        if line.contains('\0') || line.trim().is_empty() {
            continue;
        }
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
