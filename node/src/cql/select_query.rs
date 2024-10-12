//! Select query from Sql.
//!
//! This module contains functions and struct to represent the abstraction of
//! a Select Query and also to process it.
//! Provides an abstraction over a Select query. It is composed by path, columns to select
//! full where condition and order by clause
//!  
use crate::cql::conditions::{validate_condition_columns, where_condition, Condition};
use crate::cql::errors::{ErrorCql, GenericResult};
use crate::cql::file_handler::{check_columns, reader};
use std::cmp::Ordering;
use std::error::Error;
use std::fmt::Write as FmtWrite;
use std::fs::File;
use std::io::Write as IoWrite;
use std::io::{BufRead, BufReader};
use std::path::Path;

#[derive(Debug, PartialEq)]
/// Data type representing an SQL Select statement.
///
/// Where its attributes store the path of the table to process the data
/// and the list of columns to be selected with a condition and order.
pub struct SelectCql {
    /// Columns selected
    pub columns: Vec<String>,
    /// Table path
    pub path: String,
    /// Full where condition
    pub where_condition: String,
    /// Order by (Asc or Desc)
    pub order_by: Option<Vec<(String, bool)>>, // en el string va la columna, el bool es true si es DESC sino false
}

fn print_headers(indices: &mut [usize], headers: &[&str], result: &mut String) {
    let selected_headers: Vec<&str> = indices
        .iter()
        .filter_map(|&i| headers.get(i))
        .copied()
        .collect();
    let _ = writeln!(result, "{}", selected_headers.join(","));
}

fn print_data(record: Vec<&str>, selected_columns: bool, indices: &[usize], result: &mut String) {
    if selected_columns {
        let selected_fields: Vec<&str> = indices
            .iter()
            .filter_map(|&i| record.get(i).copied())
            .collect();
        // Guardar en el string `result`
        let _ = write!(result, "{}\n", selected_fields.join(","));
    } else {
        // Guardar en el string `result`
        let _ = write!(result, "{}\n", record.join(","));
    }
}

fn evaluate_where_condition<W: IoWrite>(
    line: Result<String, std::io::Error>,
    condition: &Condition,
    headers: &[&str],
    selected_columns: bool,
    indices: &[usize],
    output: &mut OutputHandler<W>,
    result: &mut String,
) -> GenericResult<()> {
    let line = line.map_err(|_| ErrorCql::Error)?;
    let record_strings: Vec<String> = line.split(',').map(|s| s.to_string()).collect();
    let record_refs: Vec<&str> = record_strings.iter().map(AsRef::as_ref).collect();

    if condition.evaluate(headers, &record_refs)? {
        if !output.is_order_by {
            print_data(record_refs, selected_columns, indices, result);
        } else {
            output.records.push(record_strings);
        }
    }
    Ok(())
}

fn order(select: SelectCql, headers: Vec<&str>, records: &mut [Vec<String>]) -> GenericResult<()> {
    if let Some(order_by) = select.order_by {
        records.sort_by(|a, b| {
            for (column, is_desc) in &order_by {
                let column_index = match headers.iter().position(|&h| h == column) {
                    Some(index) => index,
                    None => return Ordering::Equal, // si la columna no existe
                };
                let a_value = &a[column_index];
                let b_value = &b[column_index];
                // para comparar a los enteros como enteros y no como strings
                let cmp = if let (Ok(a_num), Ok(b_num)) =
                    (a_value.parse::<i32>(), b_value.parse::<i32>())
                {
                    a_num.cmp(&b_num)
                } else {
                    a_value.cmp(b_value) // si no son enteros son strings
                };
                if cmp != Ordering::Equal {
                    return if *is_desc { cmp.reverse() } else { cmp };
                }
            }
            Ordering::Equal
        });
    }
    Ok(())
}

/// Returns Ok(()) or an Error of GenericResult
///
/// Function that receives an SQL Select.
/// Opens the table; if the table does not exist, it returns an Invalid table error.
/// Checks that all columns from input exist in the table.
/// If there is order by or where condition it applies them.
/// Separate the selected records and the print them.
pub fn execute_select_query<W: IoWrite>(sel: SelectCql, output: &mut W) -> GenericResult<String> {
    let file_path = Path::new(&sel.path);
    let reader = reader(file_path)?;
    let mut lines = reader.lines();
    let header_line = lines.next().ok_or(ErrorCql::Error)??;
    let mut result = String::new();
    let headers: Vec<&str> = header_line.split(',').collect();
    let sel_cols = sel.columns[0] != "*"; // para saber si quiere todas o no
    let mut indices = Vec::new();
    let is_order = has_order(&sel);

    let mut records = if !sel.where_condition.is_empty() {
        let condition = where_condition(&sel.where_condition, &headers)?; // si hay where condition la evaluo y me quedo con lo que cumple
        validate_condition_columns(&condition, &headers)?; //valido columnas en la condición WHERE
        choose_columns(sel_cols, &sel, &headers, &mut indices, &mut result)?;
        read_where(
            &sel,
            lines,
            &headers,
            sel_cols,
            &indices,
            is_order,
            output,
            &mut result,
        )?
    } else {
        if let Some(value) = validate_order_columns(&sel, &headers) {
            return value;
        }
        choose_columns(sel_cols, &sel, &headers, &mut indices, &mut result)?; // elijo las columnas pedidas
        let records = check_order(is_order, &mut lines)?; // me fijo si hay order by
        if records.is_empty() {
            print_all(sel_cols, &mut lines, &indices, output, &mut result)?; // si no hay order by muestro directamente lo que me piden
        }
        records
    };
    order(sel, headers, &mut records)?; // ordeno los registros
    for record in records.iter() {
        let record_refs: Vec<&str> = record.iter().map(AsRef::as_ref).collect();
        print_data(record_refs, sel_cols, &indices, &mut result);
    }
    Ok(result)
}

fn validate_order_columns(
    select: &SelectCql,
    headers: &[&str],
) -> Option<Result<String, Box<dyn Error + Send + Sync>>> {
    if let Some(ref order_by) = select.order_by {
        for (column, _) in order_by {
            if !headers.contains(&column.as_str()) {
                return Some(Err(ErrorCql::InvalidColumn.into()));
            }
        }
    }
    None
}

fn print_all<W: IoWrite>(
    selected_columns: bool,
    lines: &mut std::io::Lines<BufReader<File>>,
    indices: &[usize],
    writer: &mut W,
    result: &mut String,
) -> Result<(), Box<dyn Error + Send + Sync>> {
    if selected_columns {
        // hago un cambio aca por que si viene el order by tambien quiero mostrar lo pedido solo
        for line in lines {
            process_line(line, indices, result)?;
        }
        Ok(())
    } else {
        for line in lines {
            let record = line?;
            writeln!(result, "{}", record)?;
        }
        Ok(())
    }
}

fn has_order(select: &SelectCql) -> bool {
    match &select.order_by {
        Some(vec) => !vec.is_empty(),
        None => false,
    }
}

fn choose_columns(
    selected_columns: bool,
    select: &SelectCql,
    headers: &[&str],
    indices: &mut Vec<usize>,
    result: &mut String,
) -> Result<(), Box<dyn Error + Send + Sync>> {
    if selected_columns {
        let desired_columns = &select.columns;
        check_columns(desired_columns, headers, indices)?; // chequeo que col se piden
        print_headers(indices, headers, result); // muestro los headers pedidos
    } else {
        writeln!(result, "{}", headers.join(","))?;
    };
    Ok(())
}

fn read_where<W: IoWrite>(
    select: &SelectCql,
    lines: std::io::Lines<BufReader<File>>,
    headers: &[&str],
    selected_columns: bool,
    indices: &[usize],
    is_order_by: bool,
    output_buffer: &mut W,
    result: &mut String,
) -> Result<Vec<Vec<String>>, Box<dyn Error + Send + Sync>> {
    let condition = where_condition(&select.where_condition, headers)?;
    let mut records = Vec::new(); // creo la matriz
    let mut output_handler = OutputHandler {
        records: &mut records,
        is_order_by,
        writer: output_buffer,
    };
    for line in lines {
        evaluate_where_condition(
            line,
            &condition,
            headers,
            selected_columns,
            indices,
            &mut output_handler,
            result,
        )?;
    }
    Ok(records)
}

// leo el archivo pero teniendo en cuenta que no vino el where
fn check_order(
    is_order_by: bool,
    lines: &mut std::io::Lines<BufReader<File>>,
) -> Result<Vec<Vec<String>>, Box<dyn Error + Send + Sync>> {
    let mut records = Vec::new(); // creo la matriz

    if is_order_by {
        let _ = choose_records(lines, &mut records);
    }

    Ok(records)
}

fn choose_records(
    lines: &mut std::io::Lines<BufReader<File>>,
    records: &mut Vec<Vec<String>>,
) -> Result<(), Box<dyn Error + Send + Sync>> {
    for line in lines {
        let line = line.map_err(|_| ErrorCql::Error)?;
        let record_strings: Vec<String> = line.split(',').map(|s| s.to_string()).collect();
        records.push(record_strings);
    }
    Ok(())
}

fn process_line(
    line: Result<String, std::io::Error>,
    indices: &[usize],
    result: &mut String,
) -> Result<(), Box<dyn Error + Send + Sync>> {
    let line = line.map_err(|_| ErrorCql::Error)?;
    let record: Vec<&str> = line.split(',').collect();
    let selected_fields: Vec<&str> = indices
        .iter()
        .filter_map(|&i| record.get(i))
        .copied()
        .collect();
    writeln!(result, "{}", selected_fields.join(","))?;
    Ok(())
}

// Esto lo agregue solo para poder pasarle por parametro el write a la funcion que printea el select
// sino da warning por muchos parametros en la funcion que printea
struct OutputHandler<'a, W: IoWrite> {
    records: &'a mut Vec<Vec<String>>,
    is_order_by: bool,
    writer: &'a mut W,
}

#[cfg(test)]
mod test {
    use super::*;
    use std::path::Path;

    #[test]
    fn test_unit_select() -> std::io::Result<()> {
        let directory_path = "tablas/clientes.csv";
        let select = SelectCql {
            path: directory_path.to_string(),
            columns: vec!["*".to_string()],
            where_condition: "id = 4".to_string(),
            order_by: None,
        };
        let mut output = Vec::new();
        let _ = execute_select_query(select, &mut output);
        let output_contents =
            String::from_utf8(output).expect("Failed to convert buffer to string");

        assert_eq!(
            output_contents,
            "id,nombre,apellido,email\n4,María,Rodríguez,maria.rodriguez@email.com\n"
        );
        Ok(())
    }

    #[test]
    fn test_unit_select_headers() -> GenericResult<()> {
        let directory_path = "tablas/materias.csv";
        let select = SelectCql {
            path: directory_path.to_string(),
            columns: vec!["departamento".to_string(), "nombre".to_string()],
            where_condition: "id = 4".to_string(),
            order_by: None,
        };
        let mut output = Vec::new();
        let file_path = Path::new(&select.path);
        let reader = reader(file_path)?;
        let mut lines = reader.lines();
        let header_line = lines.next().ok_or(ErrorCql::Error)??;

        let headers: Vec<&str> = header_line.split(',').collect();
        let mut indices = Vec::new();
        let mut result = String::new();

        let _ = choose_columns(true, &select, &headers, &mut indices, &mut result);
        let output_contents =
            String::from_utf8(output).expect("Failed to convert buffer to string");

        assert_eq!(output_contents, "departamento,nombre\n");
        Ok(())
    }

    #[test]
    fn test_unit_select_where() -> GenericResult<()> {
        let directory_path = "tablas/autos.csv";
        let sel = SelectCql {
            path: directory_path.to_string(),
            columns: vec!["*".to_string()],
            where_condition: "marca = 'Toyota'".to_string(),
            order_by: None,
        };
        let file_path = Path::new(&sel.path);
        let reader = reader(file_path)?;
        let mut lines = reader.lines();
        let header_line = lines.next().ok_or(ErrorCql::Error)??;

        let headers: Vec<&str> = header_line.split(',').collect();
        let mut indices = Vec::new();
        let mut records = Vec::new();
        let mut result = String::new();
        let _ = choose_columns(true, &sel, &headers, &mut indices, &mut result);
        let _ = read_where(
            &sel,
            lines,
            &headers,
            false,
            &indices,
            false,
            &mut records,
            &mut result,
        )?;

        let output_contents =
            String::from_utf8(records).expect("Failed to convert buffer to string");

        assert_eq!(output_contents, "1,Toyota,Corolla,2018,Negro,15000\n4,Toyota,Camry,2019,Azul,22000\n7,Toyota,Corolla,2018,Rojo,15000
10,Toyota,Corolla,2019,Negro,16000\n");
        Ok(())
    }

    #[test]
    fn test_unit_select_order() -> GenericResult<()> {
        let directory_path = "tablas/ordenes.csv";
        let sel = SelectCql {
            path: directory_path.to_string(),
            columns: vec!["*".to_string()],
            where_condition: "cantidad = 2".to_string(),
            order_by: Some(vec![("id_cliente".to_string(), true)]),
        };
        let file_path = Path::new(&sel.path);
        let reader = reader(file_path)?;
        let mut lines = reader.lines();
        let header_line = lines.next().ok_or(ErrorCql::Error)??;

        let headers: Vec<&str> = header_line.split(',').collect();
        let mut indices = Vec::new();
        let mut records = Vec::new();
        let mut result = String::new();
        let _ = choose_columns(true, &sel, &headers, &mut indices, &mut result);
        let mut records = read_where(
            &sel,
            lines,
            &headers,
            false,
            &indices,
            true,
            &mut records,
            &mut result,
        )?;
        order(sel, headers, &mut records)?;

        let expected_records = vec![
            vec![
                "110".to_string(),
                "6".to_string(),
                "Teléfono".to_string(),
                "2".to_string(),
            ],
            vec![
                "105".to_string(),
                "4".to_string(),
                "Mouse".to_string(),
                "2".to_string(),
            ],
            vec![
                "102".to_string(),
                "2".to_string(),
                "Teléfono".to_string(),
                "2".to_string(),
            ],
        ];
        assert_eq!(records, expected_records);
        Ok(())
    }
}
