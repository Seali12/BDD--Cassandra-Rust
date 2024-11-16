use std::collections::HashMap;
use std::io::{self, Error, ErrorKind};

#[derive(Debug, Clone)]
pub struct Record {
    pub values: Vec<String>,
    pub last_updated: u64,
}

pub fn parse_records(data: &str, records: &mut HashMap<String, Record>) -> io::Result<()> {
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

    // Modificamos el proceso para manejar los caracteres nulos
    let mut cleaned_lines = Vec::new();
    cleaned_lines.push(lines[0]); // Agregamos el header

    // Procesamos el resto de las líneas buscando registros válidos
    for line in lines.iter().skip(1) {
        // Separamos por caracteres nulos y procesamos cada parte
        for part in line.split('\0') {
            let trimmed = part.trim();
            if !trimmed.is_empty() && trimmed.contains(',') {
                cleaned_lines.push(trimmed);
            }
        }
    }

    // Pasamos las líneas limpias a load_rec
    load_rec(cleaned_lines, headers, key_indices, timestamp_idx, records);

    println!("FINAL RECORDS: {:?}", records);
    Ok(())
}

// Las demás funciones se mantienen igual
fn get_key_indices(headers: &[&str]) -> io::Result<Vec<usize>> {
    let mut indices = Vec::new();
    for (idx, &header) in headers.iter().enumerate() {
        match header {
            "last_updated" => indices.push(idx),
            _ => continue,
        }
    }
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
    println!("lines:  {:?}", lines);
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
