//! Delete query from Sql.
//!
//! This module contains functions and struct to represent the abstraction of
//! a Delete Query and also to process it.
//!  Provides an abstraction over a Delete query. It is composed by path and where condition.
//!

use crate::cql::conditions::{validate_condition_columns, where_condition};
use crate::cql::errors::{ErrorCql, GenericResult};
use crate::cql::file_handler::{create_aux_file, reader};
use std::fs::{self};
use std::io::{BufRead, Write};
use std::path::Path;

#[derive(Debug)]
/// Data type representing an SQL Delete
///
/// Where its attributes store the path of the table for processing the data
/// and the complete WHERE condition to be evaluated later.
pub struct DeleteCql {
    /// Path to the table
    pub path: String,
    // Full where condition from the input
    pub where_condition: String,
}
/// Returns Ok(()) or an Error of GenericResult
///
/// Function that receives an SQL Delete statement and executes it.
/// Opens the file and a temporary file for modifications.
/// Validates that the table exists and that the columns are correct.
/// Finally, replaces the original file with the temporary one.
/// Returns an error if any occurs.
pub fn execute_delete_query(delete: DeleteCql) -> GenericResult<()> {
    let file_path = Path::new(&delete.path);
    let reader = reader(file_path)?;
    let (aux_path, mut aux_file) = create_aux_file(file_path)?; // creo un nuevo arch para poner los registros que van y reemplazar el original

    let mut lines = reader.lines();
    let header_line = lines.next().ok_or(ErrorCql::Error)??;
    let headers: Vec<&str> = header_line.split(',').map(|s| s.trim()).collect();
    writeln!(aux_file, "{}", header_line)?;

    let condition = if !delete.where_condition.is_empty() {
        Some(where_condition(&delete.where_condition, &headers)?)
    } else {
        None
    };
    if let Some(ref condition) = condition {
        validate_condition_columns(condition, &headers)?; // me fijo que existan las columnas del where
    }
    for line in lines {
        let line = line?;
        let record: Vec<&str> = line.split(',').collect();
        if let Some(ref condition) = condition {
            if !condition.evaluate(&headers, &record)? {
                writeln!(aux_file, "{}", line)?; // si el registro NO cumple la condicion entonces se queda
            }
        }
    }
    fs::rename(aux_path, file_path)?;
    Ok(())
}

// UNIT TESTS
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
        Ok(contents)
    }

    #[test]
    fn test_unit_delete() -> std::io::Result<()> {
        let original_path = "src/cql/tablas/clientes.csv";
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

        let delete = DeleteCql {
            path: directory_path,
            where_condition: "id = 4".to_string(),
        };

        let _ = execute_delete_query(delete);

        let output_contents = read_file_contents(temp_output_file.to_str().unwrap())?;

        assert_eq!(
            output_contents,
            "id,nombre,apellido,email\n1,Juan,Pérez,juan.perez@email.com\n2,Ana,López,ana.lopez@email.com\n3,Carlos,Gómez,carlos.gomez@email.com\n5,José,López,jose.lopez@email.com\n6,Laura,Fernández,laura.fernandez@email.com\n");
        std::fs::remove_file(temp_output_file)?;
        Ok(())
    }

    #[test]
    fn test_unit_delete_condition() -> std::io::Result<()> {
        let original_path = "src/cql/tablas/empleados.csv";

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

        let delete = DeleteCql {
            path: directory_path,
            where_condition: "nombre = 'Laura' AND edad = 47 OR nombre = 'Lucía'".to_string(),
        };

        let _ = execute_delete_query(delete);

        let output_contents = read_file_contents(temp_output_file.to_str().unwrap())?;

        assert_eq!(
            output_contents,
            "nombre,apellido,edad,email,profesion
Laura,Domínguez,41,ldominguez@gmail.com,enfermera
Pedro,Fernández,33,pfernandez@gmail.com,diseñador
Diego,Navarro,39,dnavarro@gmail.com,empresario
Paula,Hernández,31,phernandez@gmail.com,publicista\n"
        );
        std::fs::remove_file(temp_output_file)?;
        Ok(())
    }
}
