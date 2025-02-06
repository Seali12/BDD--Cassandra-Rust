//! Operations releated with files.
//!
//! This module contains functions and to handle files. To read a file,
//! create an auxiliar file, read lines and validate columns in a file

use crate::cql::errors::{ErrorCql, GenericResult};
use std::error::Error;
use std::fs::{self, File, OpenOptions};
use std::io::{self, BufReader};
use std::path::{Path, PathBuf};

/// Returns a new file.
///
/// Creates an extension of original file.
/// Receives the original path and create the file from there.
///
pub fn create_aux_file(
    file_path: &Path,
) -> Result<(std::path::PathBuf, File), Box<dyn Error + Send + Sync>> {
    let aux_path = file_path.with_extension("tmp");
    let aux_file = OpenOptions::new()
        .write(true)
        .create(true)
        .truncate(true)
        .open(&aux_path)?;
    Ok((aux_path, aux_file))
}

/// Returns a buffer reader with the file open.
///
/// Creates a reader for the file.
/// Receives the original path and open the file.
///
pub fn reader(file_path: &Path) -> Result<BufReader<File>, Box<dyn Error + Send + Sync>> {
    match File::open(file_path) {
        Ok(file) => {
            let reader = BufReader::new(file);
            Ok(reader)
        }
        Err(_) => Err(Box::new(ErrorCql::InvalidTable)),
    }
}

/// Returns Ok(()) or Invalid column.
///
/// Check if columns are in the table.
/// Receives the desired coumns from the query, the headers from table and index to match
/// desired columns with headers. If some of the desired columns are not in the table return invalid column error.
/// Headers must be in csv format
///
pub fn check_columns(
    desired_columns: &[String],
    headers: &[&str],
    indices: &mut Vec<usize>,
) -> GenericResult<()> {
    //busco los headers que se me pidio en la consulta
    for col in desired_columns {
        if let Some(index) = headers.iter().position(|&h| h == col.as_str()) {
            indices.push(index);
        } else {
            return Err(ErrorCql::InvalidColumn.into()); // si la columna no esta en el arch error
        }
    }
    Ok(())
}
/// If a file does not exist, create it with the t_name in the base_file
pub fn create_or_load_file(t_name: &str, base_file: &str) -> io::Result<PathBuf> {
    let path = format!("../flights_id/{}.txt", t_name);
    let file_path = PathBuf::from(&path);
    if !file_path.exists() {
        println!(
            "El archivo no existe. Creando uno nuevo basado en '{}'.",
            base_file
        );
        let base_path = PathBuf::from(base_file);
        if !base_path.exists() {
            return Err(io::Error::new(
                io::ErrorKind::NotFound,
                "El archivo base no existe",
            ));
        }
        fs::copy(&base_path, &file_path)?;
        println!(
            "Archivo '{}' creado exitosamente a partir de '{}'.",
            t_name, base_file
        );
    } else {
        println!("El archivo '{}' ya existe. No se necesita crear.", t_name);
    }

    Ok(file_path)
}
