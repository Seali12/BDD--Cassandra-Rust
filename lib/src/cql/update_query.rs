//! Update query from Sql.
//!
//! This module contains functions and struct to represent the abstraction of
//! a Update Query and also to process it.
//! Provides an abstraction over a Update query. It is composed by path, set that are
//! values for Update and full where condition.
//!  

use crate::cql::conditions::{validate_condition_columns, where_condition, Condition};
use crate::cql::errors::{ErrorCql, GenericResult};
use crate::cql::file_handler::{create_aux_file, reader};
use crate::cql::parser::parse_set_clause;
use std::error::Error;
use std::fs::{self, File};
use std::io::{BufRead, BufReader, Write};
use std::path::Path;
use std::time::{SystemTime, UNIX_EPOCH};

#[derive(Debug)]
/// Data type representing an SQL Update statement.
///
/// Where its attributes store the path of the table to process the data
/// and the list of columns and values to be updated with a where condition.
pub struct UpdateCql {
    /// Table path
    pub path: String,
    /// List of columns and its values to set
    pub set: Vec<String>,
    /// Full where condition
    pub where_condition: String,
}

fn evaluate_where_condition(
    record: &[String],
    condition: &Condition,
    headers: &[&str],
) -> GenericResult<bool> {
    let record_refs: Vec<&str> = record.iter().map(AsRef::as_ref).collect();
    condition.evaluate(headers, &record_refs) // evaluo la condicion usando Condition
}

fn get_current_timestamp() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_millis() as u64
}

fn update_value(
    record: &mut [String],
    updated_set: &[(String, String)],
    headers: &[&str],
) -> GenericResult<()> {
    for (col, new_value) in updated_set {
        if let Some(index) = headers.iter().position(|&h| h == col) {
            record[index] = new_value.to_string();
        } else {
            return Err(Box::new(ErrorCql::InvalidColumn));
        }
    }

    if let Some(timestamp_idx) = headers.iter().position(|&h| h == "last_updated") {
        record[timestamp_idx] = get_current_timestamp().to_string();
    }

    Ok(())
}
/// Returns Ok(()) or an Error of GenericResult
///
/// Function that receives an SQL Update.
/// Opens the table; if the table does not exist, it returns an Invalid table error.
/// Checks that all columns from input exist in the table.
/// Opens a temporary file to write the updated records
/// Evaluate which record must be updated. Then write the updated record in temporary file
/// Rename original file with temporary file.
pub fn execute_update_query(update: UpdateCql) -> GenericResult<()> {
    let file_path = Path::new(&update.path);
    let reader = reader(file_path)?;
    let (aux_path, mut aux_file) = create_aux_file(file_path)?; // arch auxiliar donde voy a generar los update

    let mut lines = reader.lines();
    let header_line = lines.next().ok_or(ErrorCql::Error)??;
    let headers: Vec<&str> = header_line.split(',').map(|s| s.trim()).collect();

    writeln!(aux_file, "{}", header_line)?;
    validate_columns(&update.set, &headers)?;
    let set_clause = parse_set_clause(&update.set)?;
    let condition = if !update.where_condition.is_empty() {
        Some(where_condition(&update.where_condition, &headers)?)
    } else {
        None
    };
    if let Some(ref condition) = condition {
        validate_condition_columns(condition, &headers)?;
    }

    write_new_records(lines, condition, headers, set_clause, aux_file)?;
    fs::rename(aux_path, file_path)?; // cuando se escribieron los registros actualizados reemplazo el archivo
    Ok(())
}

fn write_new_records(
    lines: std::io::Lines<BufReader<File>>,
    condition: Option<Condition>,
    headers: Vec<&str>,
    updated_set: Vec<(String, String)>,
    mut aux_file: File,
) -> Result<(), Box<dyn Error + Send + Sync>> {
    for line in lines {
        let line = line?;
        let mut record: Vec<String> = line.split(',').map(|s| s.to_string()).collect();
        let should_update = if let Some(ref cond) = condition {
            evaluate_where_condition(&record, cond, &headers) // evaluo la condicion del where para ver si hay que hacer update
        } else {
            Ok(true)
        };
        if should_update? {
            update_value(&mut record, &updated_set, &headers)?; // actualizo
        }
        writeln!(aux_file, "{}", record.join(","))?; // escribo el registro actualizado
    }
    Ok(())
}

fn validate_columns(set: &[String], headers: &[&str]) -> GenericResult<()> {
    let set_columns: Result<Vec<&str>, ErrorCql> = set
        .iter()
        .map(|assignment| {
            assignment
                .split('=')
                .next()
                .map(|col| col.trim())
                .ok_or(ErrorCql::InvalidSyntax)
        })
        .collect();
    let set_columns = set_columns?;

    for col in set_columns.iter() {
        if !headers.contains(col) {
            return Err(
                Box::new(ErrorCql::InvalidColumn) as Box<dyn std::error::Error + Send + Sync>
            );
        }
    }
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
    fn test_unit_update() -> std::io::Result<()> {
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

        let update = UpdateCql {
            path: directory_path,
            set: vec!["email = mrodriguez@hotmail.com".to_string()],
            where_condition: "id = 4".to_string(),
        };

        let _ = execute_update_query(update);

        let output_contents = read_file_contents(temp_output_file.to_str().unwrap())?;

        assert_eq!(
            output_contents,
            "id,nombre,apellido,email\n1,Juan,Pérez,juan.perez@email.com\n2,Ana,López,ana.lopez@email.com\n3,Carlos,Gómez,carlos.gomez@email.com\n4,María,Rodríguez,mrodriguez@hotmail.com\n5,José,López,jose.lopez@email.com\n6,Laura,Fernández,laura.fernandez@email.com\n");
        std::fs::remove_file(temp_output_file)?;
        Ok(())
    }

    #[test]
    fn test_unit_update_multiple_values() -> std::io::Result<()> {
        let original_path = "src/cql/tablas/autos.csv";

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

        let update = UpdateCql {
            path: directory_path,
            set: vec!["color = Rosa".to_string(), "precio = 200".to_string()],
            where_condition: "marca = 'Toyota'".to_string(),
        };

        let _ = execute_update_query(update);

        let output_contents = read_file_contents(temp_output_file.to_str().unwrap())?;

        assert_eq!(
            output_contents,
            "id,marca,modelo,año,color,precio
1,Toyota,Corolla,2018,Rosa,200
2,Honda,Civic,2020,Blanco,20000
3,Ford,Focus,2018,Rojo,18000
4,Toyota,Camry,2019,Rosa,200
5,Honda,Accord,2018,Negro,21000
6,Ford,Mustang,2021,Rojo,30000
7,Toyota,Corolla,2018,Rosa,200
8,Honda,Civic,2019,Blanco,19000
9,Ford,Fiesta,2017,Azul,14000
10,Toyota,Corolla,2019,Rosa,200\n"
        );
        std::fs::remove_file(temp_output_file)?;
        Ok(())
    }

    #[test]
    fn test_unit_update_condition() -> std::io::Result<()> {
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

        let update = UpdateCql {
            path: directory_path,
            set: vec!["edad = 70".to_string()],
            where_condition: "nombre = 'Laura' OR nombre = 'Lucía'".to_string(),
        };

        let _ = execute_update_query(update);

        let output_contents = read_file_contents(temp_output_file.to_str().unwrap())?;

        assert_eq!(
            output_contents,
            "nombre,apellido,edad,email,profesion
Laura,Domínguez,70,ldominguez@gmail.com,enfermera
Pedro,Fernández,33,pfernandez@gmail.com,diseñador
Lucía,Ramos,70,lramos@gmail.com,psicóloga
Diego,Navarro,39,dnavarro@gmail.com,empresario
Paula,Hernández,31,phernandez@gmail.com,publicista\n"
        );
        std::fs::remove_file(temp_output_file)?;
        Ok(())
    }
}
