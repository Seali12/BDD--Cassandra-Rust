//! Insert query from Sql.
//!
//! This module contains functions and struct to represent the abstraction of
//! a Insert Query and also to process it.
//! Provides an abstraction over a Insert query. It is composed by path, values to insert
//! and into to know where insert.
//!
use crate::cql::errors::{ErrorCql, GenericResult};
use crate::cql::file_handler::{check_columns, reader};
use std::error::Error;
use std::fs::{File, OpenOptions};
use std::io::{BufRead, Read, Seek, SeekFrom, Write};
use std::path::Path;
use std::time::{SystemTime, UNIX_EPOCH};

#[derive(Debug)]
/// Data type representing an SQL Insert statement.
///
/// Where its attributes store the path of the table to process the data
/// and the list of columns and values to be inserted.
pub struct InsertCql {
    /// Table path
    pub path: String,
    /// List of column names
    pub into: Vec<String>,
    /// List of records to insert
    pub values: Vec<Vec<String>>,
}

fn get_current_timestamp() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_millis() as u64
}

/// Returns Ok(()) or an Error of GenericResult
///
/// Function that receives an SQL Insert.
/// Opens the table; if the table does not exist, it returns an error.
/// Checks that all columns from input exist in the table.
/// Generates the new record and then writes the new record to the original file.
pub fn execute_insert_query(insert: InsertCql) -> GenericResult<()> {
    let file_path = Path::new(&insert.path);
    let reader = reader(file_path)?;
    let mut lines = reader.lines();
    let header_line = lines.next().ok_or(ErrorCql::Error)??;
    let headers: Vec<&str> = header_line.split(',').collect();
    let mut indices = Vec::new();

    check_columns(&insert.into, &headers, &mut indices)?;
    let mut file = check_newline(file_path)?;

    for value_set in insert.values.iter() {
        let mut new_record = vec!["".to_string(); headers.len()];
        for (value_idx, column_value) in value_set.iter().enumerate() {
            if let Some(&header_idx) = indices.get(value_idx) {
                new_record[header_idx] = column_value.to_string();
            }
        }

        if let Some(timestamp_idx) = headers.iter().position(|&h| h == "last_updated") {
            new_record[timestamp_idx] = get_current_timestamp().to_string();
        }

        let mut new_record_line = new_record.join(",");
        new_record_line = new_record_line.replace('\'', "");
        writeln!(file, "{}", new_record_line)?;
    }
    Ok(())
}

fn check_newline(file_path: &Path) -> Result<File, Box<dyn Error + Send + Sync>> {
    let mut file = OpenOptions::new().read(true).append(true).open(file_path)?;

    file.seek(SeekFrom::End(-1))?;
    let mut buffer = [0; 1];
    file.read_exact(&mut buffer)?;
    let ends_with_newline = buffer[0] == b'\n';

    if !ends_with_newline {
        writeln!(file)?; //salto de línea
    }
    Ok(file)
}

#[cfg(test)]
mod test {
    use super::*;
    use std::fs;
    use std::fs::File;
    use std::io::{self, Read};
    use std::path::{Path, PathBuf};

    fn create_temp_file(original_path: &str) -> io::Result<PathBuf> {
        let original_path = Path::new(original_path);
        let directory = original_path.parent().unwrap();

        let temp_file_name = format!(
            "{}_temp.csv",
            original_path.file_stem().unwrap().to_str().unwrap()
        );
        let temp_file_path = directory.join(&temp_file_name);
        fs::copy(original_path, &temp_file_path)?;
        Ok(temp_file_path)
    }

    fn read_file_contents(path: &str) -> io::Result<String> {
        let mut file = File::open(path)?;
        let mut contents = String::new();
        file.read_to_string(&mut contents)?;
        let normalized_contents = contents.replace("\r\n", "\n");

        Ok(normalized_contents)
    }

    #[test]
    fn test_unit_insert() -> std::io::Result<()> {
        let original_path = "src/cql/tablas/person.csv";
        let temp_output_file = create_temp_file(original_path)?;
        let file_name = temp_output_file.file_stem().unwrap().to_str().unwrap();
        let mut directory_path = temp_output_file
            .parent()
            .unwrap()
            .to_str()
            .unwrap()
            .to_string();
        directory_path.push('/');
        directory_path.push_str(file_name);
        directory_path.push_str(".csv");

        let insert = InsertCql {
            path: directory_path,
            into: vec![
                "id".to_string(),
                "firstname".to_string(),
                "lastname".to_string(),
                "age".to_string(),
                "place_of_birth".to_string(),
            ],
            values: vec![vec![
                "10".to_string(),
                "Pedro".to_string(),
                "Sanchez".to_string(),
                "80".to_string(),
                "Singapur".to_string(),
            ]],
        };

        let _ = execute_insert_query(insert);

        let output_contents = read_file_contents(temp_output_file.to_str().unwrap())?;

        assert_eq!(
            output_contents,
            "id,firstname,lastname,age,place_of_birth
2,Jane,Smith,25,Los Angeles
3,Yorgos,Baker,45,New York
3,Emily,Jones,30,Houston
5,Michael,Williams,40,Chicago
11,Linda,Martinez,28,San Francisco
8,Yorgos,Baker,33,Boston
7,Robert,Johnson,55,Houston
8,David,Garcia,50,San Francisco
9,David,Ortega,50,San Francisco
10,Martin,Garcia,89,San Francisco
10,Pedro,Sanchez,80,Singapur
"
        );
        std::fs::remove_file(temp_output_file)?;
        Ok(())
    }

    #[test]
    fn test_unit_insert_two() -> std::io::Result<()> {
        let original_path = "src/cql/tablas/alumnos.csv";

        let temp_output_file = create_temp_file(original_path)?;
        let file_name = temp_output_file.file_stem().unwrap().to_str().unwrap();
        let mut directory_path = temp_output_file
            .parent()
            .unwrap()
            .to_str()
            .unwrap()
            .to_string();
        directory_path.push('/');
        directory_path.push_str(file_name);
        directory_path.push_str(".csv");

        let insert = InsertCql {
            path: directory_path,
            into: vec![
                "nombre".to_string(),
                "apellido".to_string(),
                "correo electronico".to_string(),
            ],
            values: vec![
                vec![
                    "Pedro".to_string(),
                    "Sanchez".to_string(),
                    "pepe@gmail".to_string(),
                ],
                vec![
                    "Jhon".to_string(),
                    "Doe".to_string(),
                    "doe@gmail".to_string(),
                ],
            ],
        };

        let _ = execute_insert_query(insert);

        let output_contents = read_file_contents(temp_output_file.to_str().unwrap())?;

        assert_eq!(
            output_contents,
            "padron,nombre,apellido,correo electronico
1089,Juan,Pérez,juan.perez@email.com
1208,Ana,López,ana.lopez@email.com
2344,Carlos,Gómez,carlos.gomez@email.com
4567,María,Rodríguez,maria.rodriguez@email.com
5123,José,López,jose.lopez@email.com
6332,Laura,Fernández,laura.fernandez@email.com
,Pedro,Sanchez,pepe@gmail
,Jhon,Doe,doe@gmail
"
        );
        std::fs::remove_file(temp_output_file)?;
        Ok(())
    }

    #[test]
    fn test_unit_insert_invalid_syntax() -> std::io::Result<()> {
        let original_path = "src/cql/tablas/ordenes.csv";
        let temp_output_file = create_temp_file(original_path)?;
        let file_name = temp_output_file.file_stem().unwrap().to_str().unwrap();
        let mut directory_path = temp_output_file
            .parent()
            .unwrap()
            .to_str()
            .unwrap()
            .to_string();
        directory_path.push('/');
        directory_path.push_str(file_name);
        directory_path.push_str(".csv");

        let insert = InsertCql {
            path: directory_path,
            into: vec![
                "id".to_string(),
                "id_cliente".to_string(),
                "producto".to_string(),
            ],
            values: vec![
                vec!["80".to_string()],
                vec!["76".to_string(), "12".to_string(), "Laptop".to_string()],
            ],
        };

        let result = execute_insert_query(insert);

        match result {
            Ok(_) => {}
            Err(e) => {
                let error: Box<dyn Error + Send + Sync> = e.into();
                assert!(matches!(
                    error.downcast_ref::<ErrorCql>(),
                    Some(&ErrorCql::InvalidSyntax)
                ));
            }
        }
        Ok(())
    }
}
