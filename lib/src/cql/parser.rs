//! Parser for input.
//!
//! This module contains functions and enum to parse different type of querys.
//! Also contais an enum to create a QueryCql depending on the kind of query.
//! Parse input and create the query.
//!

use crate::cql::create_table_query::CreateTableCql;
use crate::cql::delete_query::DeleteCql;
use crate::cql::errors::{ErrorCql, GenericResult};
use crate::cql::insert_query::InsertCql;
use crate::cql::select_query::SelectCql;
use crate::cql::update_query::UpdateCql;
use crate::record::{parse_records, Record};

use std::collections::{HashMap, HashSet};
use std::error::Error;
use std::fs::{self};
use std::io::{self};
use std::path::Path;

use super::create_table_query;

#[derive(Debug)]
/// Enum that represent a kinf of Cql query. It contain the available querys
pub enum QueryCql {
    Select(SelectCql),
    Update(UpdateCql),
    Insert(InsertCql),
    Delete(DeleteCql),
    Create(CreateTableCql),
}

fn add_spaces_around_operators(input: &str) -> GenericResult<String> {
    let mut result = String::new();
    let mut chars = input.chars().peekable(); // peek puede ver el prox caracter
    while let Some(c) = chars.next() {
        // recorro los caracteres
        if matches!(c, '>' | '<' | '=' | '!') {
            if let Some(&next) = chars.peek() {
                // me fijo que le sigue al operador para saber dond poner el espacio
                if next == '=' {
                    // para operadores como <= o >=, para que no me los separe
                    result.push(' ');
                    result.push(c);
                    if let Some(next_char) = chars.next() {
                        result.push(next_char);
                    } else {
                        return Err(ErrorCql::Error.into());
                    }
                    result.push(' ');
                    continue;
                }
            }
            result.push(' ');
            result.push(c);
            result.push(' ');
        } else {
            result.push(c);
        }
    }
    Ok(result)
}

fn parse_create(query: &mut [String]) -> GenericResult<CreateTableCql> {
    let query_str = &query[2];
    create_table_query::parse_create_table(query_str)
}

fn parse_where(right: &mut [String]) -> GenericResult<String> {
    let query = &right[0];

    let mut where_condition = if query.contains("WHERE") && query.contains("ORDER BY") {
        query.split("ORDER BY").collect::<Vec<&str>>()[0]
            .split("WHERE")
            .collect::<Vec<&str>>()[1]
            .trim()
            .to_string()
    } else if query.contains("WHERE") {
        query.split("WHERE").collect::<Vec<&str>>()[1]
            .trim()
            .to_string()
    } else {
        "".to_string()
    };
    where_condition = where_condition.replace('\n', " ");
    where_condition = where_condition.replace(';', "");

    where_condition = add_spaces_around_operators(&where_condition)?;
    Ok(where_condition)
}

fn parse_order_by(query_parts: &mut [String]) -> GenericResult<Option<Vec<(String, bool)>>> {
    let query = &query_parts[0];
    if query.contains("ORDER BY") {
        let split: Vec<&str> = query.split("ORDER BY").collect(); // separo por "ORDER BY"
        if split.len() > 1 {
            let order_by_part = split[1].replace(';', ""); // quitamos el ";" final
            let columns: Vec<&str> = order_by_part.split(',').collect(); // divido por comas
            let mut orderings = Vec::new();
            let quantity: Vec<&str> = order_by_part.split_whitespace().collect();
            if quantity.len() > 2 && !order_by_part.contains(',') {
                return Err(ErrorCql::InvalidSyntax.into());
            }

            for column in columns {
                let split_order: Vec<&str> = column.split_whitespace().collect();
                if split_order.len() >= 2 {
                    let column_name = split_order[0].to_string(); // nombre de la columna
                    let descending = split_order[1].contains("DESC"); //si es DESC o no
                    orderings.push((column_name, descending));
                } else if split_order.len() == 1 {
                    orderings.push((split_order[0].to_string(), false));
                }
            }
            return Ok(Some(orderings));
        }
    }
    Ok(None)
}

fn parse_path(path: &mut String, right: &mut [String], type_q: &str) {
    path.push('/'); // Añado una / por si la tabla no viene con / al final en la ruta
    if type_q == "select" || type_q == "delete" {
        //leo la parte del from, osea el nombre del arch
        let from_clause = right[0].split("WHERE").collect::<Vec<&str>>()[0]
            .split("FROM")
            .collect::<Vec<&str>>()[1]
            .trim();
        let from_and_order = from_clause.split("ORDER BY").collect::<Vec<&str>>()[0].trim();
        path.push_str(from_and_order);
    } else if type_q == "update" {
        let from_clause = right[0].split("SET").collect::<Vec<&str>>()[0]
            .split("UPDATE")
            .collect::<Vec<&str>>()[1]
            .trim(); // primero el from para saber de donde leer, trim es para sacar espacios extra al inicio o fin
        path.push_str(from_clause);
    } else if type_q == "insert" {
        let file_name = right[0].split('(').collect::<Vec<&str>>()[0]
            .split("INTO")
            .collect::<Vec<&str>>()[1]
            .trim(); // primero el from para saber de donde leer, trim es para sacar espacios extra al inicio o fin
        path.push_str(file_name);
    }
    path.retain(|c| c != ';'); // borro el ; si es que viene
    path.push_str(".csv"); // le agrego el .csv
}

fn parse_select(query: &mut [String]) -> GenericResult<SelectCql> {
    let (left, right) = query.split_at_mut(2); // Parto la entrada en dos, el comando con la ruta y la query
    let path = &mut left[1];
    parse_path(path, right, "select"); // le agrego a la path el archivo.csv

    let select_clause = right[0].split("FROM").collect::<Vec<&str>>()[0]
        .replace("SELECT", "")
        .trim()
        .to_string();

    let columns = select_clause
        .split(',')
        .map(|col| col.trim().to_string())
        .collect::<Vec<String>>(); // Mapeo las columnas que me piden

    let where_clause = parse_where(right)?;

    let order_by_clause = parse_order_by(right)?;
    if right[0].contains("WHERE") && where_clause.is_empty() {
        return Err(ErrorCql::InvalidSyntax.into());
    }

    Ok(SelectCql {
        columns,
        path: path.to_string(),
        where_condition: where_clause,
        order_by: order_by_clause,
    })
}

fn parse_update(query: &mut [String]) -> GenericResult<UpdateCql> {
    let (left, right) = query.split_at_mut(2); // parto la entrada en dos el comando con la path y la query
    let path = &mut left[1];
    parse_path(path, right, "update");

    let set_clause = right[0].split("SET").collect::<Vec<&str>>()[1] // leo las clauses del set, osea que modificar y como
        .split("WHERE") // hago un split en SET y en WHERE y con collect me quedo lo que esta entre SET y WHERE
        .collect::<Vec<&str>>()[0]
        .trim()
        .replace('\'', "");

    let set_assignments: Vec<String> = set_clause
        .split(',')
        .map(|s| s.trim().to_string())
        .collect(); // cargo las modificaciones que se queiren hacer a un vec
    let where_condition = parse_where(right)?;
    if set_assignments[0].is_empty() {
        return Err(ErrorCql::InvalidSyntax.into());
    }
    Ok(UpdateCql {
        path: path.to_string(),
        set: set_assignments,
        where_condition,
    })
}

fn check_values(
    values: &[Vec<String>],
    columns: &[String],
) -> Option<Result<InsertCql, Box<dyn Error + Send + Sync>>> {
    for value in values.iter() {
        if columns.len() != value.len() {
            return Some(Err(ErrorCql::InvalidSyntax.into()));
        }
    }
    None
}

fn parse_values(full_input: &str) -> Vec<Vec<String>> {
    let values_part = full_input.split("VALUES").nth(1).unwrap_or("").trim(); // lo separo para tomar lo que esta despeus del Values
    let values_groups: Vec<Vec<String>> = values_part // armo los sub grupos que estan separados con () y ,
        .split("), (")
        .map(|group| {
            // Limpiar paréntesis externos y separar por comas
            group
                .trim_matches(|c| c == '(' || c == ')')
                .split(',')
                .map(|s| s.trim().to_string())
                .collect()
        })
        .collect();
    values_groups
}

fn parse_columns(columns_str: &str) -> Vec<String> {
    let mut columns = Vec::new();
    let mut current_column = String::new();
    let mut inside_quotes = false;

    for c in columns_str.chars() {
        if c == '"' {
            inside_quotes = !inside_quotes;
        } else if c == ',' && !inside_quotes {
            // ahora separo las col del insert por ,
            columns.push(current_column.trim().to_string());
            current_column = String::new();
        } else {
            current_column.push(c);
        }
    }
    if !current_column.is_empty() {
        columns.push(current_column.trim().to_string());
    }
    columns
}

fn parse_insert(query: &mut [String]) -> GenericResult<InsertCql> {
    let (left, right) = query.split_at_mut(2); // parto la entrada en dos el comando con la path y la query
    let path = &mut left[1];
    parse_path(path, right, "insert");
    if path.contains("VALUE") {
        return Err(ErrorCql::InvalidSyntax.into());
    }
    let into_clause: Vec<&str> = right[0].split('(').collect();
    let mut columns: Vec<String> = Vec::new();

    if into_clause.len() > 1 {
        let columns_str = into_clause[1].split(')').collect::<Vec<&str>>()[0].trim();
        columns = parse_columns(columns_str);
    }

    right[0] = right[0].replace(';', "");
    let values = parse_values(&right[0]);

    if values[0].contains(&"".to_string()) && values.len() == 1 {
        return Err(ErrorCql::InvalidSyntax.into());
    }
    if let Some(value) = check_values(&values, &columns) {
        return value;
    }
    Ok(InsertCql {
        path: path.to_string(),
        into: columns,
        values,
    })
}

fn parse_delete(query: &mut [String]) -> GenericResult<DeleteCql> {
    let (left, right) = query.split_at_mut(2); // Parto la entrada en dos, el comando con la ruta y la query
    let path = &mut left[1];
    parse_path(path, right, "delete"); // le agrego a la path el archivo.csv

    let where_condition = parse_where(right)?;
    if right[0].contains("WHERE") && where_condition.is_empty() {
        return Err(ErrorCql::InvalidSyntax.into());
    }
    Ok(DeleteCql {
        path: path.to_string(),
        where_condition,
    })
}

/// Returns a GenericResult with a QueryCql
///
/// Parse the asked query: select, insert, update or delete.
/// Receives the arguments from input.
/// Using pattern matching parse the query.
///
pub fn parser(args: &mut [String]) -> GenericResult<QueryCql> {
    if args.len() < 3 {
        return Err(ErrorCql::InvalidSyntax.into());
    }
    let is_valid_select = args[2].contains("SELECT") && args[2].contains("FROM");
    let is_valid_uptdate = args[2].contains("UPDATE") && args[2].contains("SET");
    let is_valid_delete = args[2].contains("DELETE") && args[2].contains("FROM");
    let is_valid_insert =
        args[2].contains("INSERT") && args[2].contains("INTO") && args[2].contains("VALUES");
    let is_valid_create = args[2].contains("CREATE TABLE");

    if is_valid_create {
        match parse_create(args) {
            Ok(create_sql) => Ok(QueryCql::Create(create_sql)),
            Err(e) => Err(e),
        }
    } else if is_valid_select {
        match parse_select(args) {
            Ok(select_sql) => Ok(QueryCql::Select(select_sql)),
            Err(e) => Err(e),
        }
    } else if is_valid_uptdate {
        match parse_update(args) {
            Ok(update_sql) => Ok(QueryCql::Update(update_sql)),
            Err(e) => Err(e),
        }
    } else if is_valid_insert {
        match parse_insert(args) {
            Ok(insert_sql) => Ok(QueryCql::Insert(insert_sql)),
            Err(e) => Err(e),
        }
    } else if is_valid_delete {
        match parse_delete(args) {
            Ok(delete_sql) => Ok(QueryCql::Delete(delete_sql)),
            Err(e) => Err(e),
        }
    } else {
        Err(ErrorCql::InvalidSyntax.into())
    }
}

/// Returns a Vector<(String,String)>, (column, value)
///
/// Parses the entire SET clause and split it in column | value.
/// It receive a full set clause as a string.
/// If any part of the condition is wrong, it returns a "invalid syntax" error.
///
pub fn parse_set_clause(set: &[String]) -> GenericResult<Vec<(String, String)>> {
    set.iter()
        .map(|assignment| {
            let split: Vec<&str> = assignment.split('=').map(|s| s.trim()).collect();
            if split.len() == 2 {
                // hago un split de la condcion del set para separarlo en coumna | valor
                Ok((
                    split[0].to_string(),
                    split[1].trim_matches('\'').to_string(),
                ))
            } else {
                Err(Box::new(ErrorCql::InvalidSyntax) as Box<dyn std::error::Error + Send + Sync>)
            }
        })
        .collect::<Result<Vec<_>, Box<dyn std::error::Error + Send + Sync>>>()
}

/// Modifies a CQL query by appending an ID to the table name based .
/// searches for a table name keyword ("table") in the query string, and when found,
/// it either appends or modifies the table name with the provided IDs (`id_table` and `id_folder`)
/// based on the specified `table_type`.
pub fn add_id_to_table_name(
    query: &str,
    id_table: &String,
    id_folder: &String,
    table_type: i32,
) -> String {
    let query_lower = query.to_lowercase();
    let (keyword, keyword_pos) = find_keyword(&query_lower);

    if let Some(pos) = keyword_pos {
        let before_keyword = &query[..pos + keyword.len()];
        let after_keyword = &query[pos + keyword.len()..].trim();

        if let Some(space_pos) = after_keyword.find(' ') {
            if keyword == "table" {
                let table_name = &after_keyword[..space_pos];
                let rest_of_query = &after_keyword[space_pos..];
                let modified_table_name = add_type_to_new_table(table_name, table_type);
                return format!(
                    "{} {}{}",
                    before_keyword, modified_table_name, rest_of_query
                );
            }
            //manejo para el resto de querys
            let table_name = &after_keyword[..space_pos];
            let rest_of_query = &after_keyword[space_pos..];
            let modified_table_name =
                add_node_to_table(id_folder, table_name, id_table, table_type);
            format!(
                "{} {}{}",
                before_keyword, modified_table_name, rest_of_query
            )
        } else {
            let table_name = after_keyword;
            let modified_table_name =
                add_node_to_table(id_folder, table_name, id_table, table_type);
            format!("{} {}", before_keyword, modified_table_name)
        }
    } else {
        query.to_string()
    }
}

fn add_node_to_table(
    id_folder: &String,
    table_name: &str,
    id_table: &String,
    table_type: i32,
) -> String {
    let modified_table_name: String = if table_type == 0 {
        format!("nodo{}/{}Origen{}", id_folder, table_name, id_table)
    } else if table_type == 1 {
        format!("nodo{}/{}Destino{}", id_folder, table_name, id_table)
    } else {
        format!("nodo{}/{}{}", id_folder, table_name, id_table)
    };
    modified_table_name
}

fn add_type_to_new_table(table_name: &str, table_type: i32) -> String {
    if table_type == 0 {
        format!("{}Origen", table_name)
    } else if table_type == 1 {
        format!("{}Destino", table_name)
    } else {
        table_name.to_string()
    }
}

fn find_keyword(query: &str) -> (&str, Option<usize>) {
    let keywords = ["from", "into", "update", "table"];
    for &keyword in &keywords {
        if let Some(pos) = query.find(keyword) {
            return (keyword, Some(pos));
        }
    }
    ("", None)
}
/// Prepares a line argument vector to be used by the parser.
pub fn prepare_query_for_parser(input: &str) -> Vec<String> {
    vec![
        "cargo run".to_string(),
        "tablas".to_string(),
        input.to_string(),
    ]
}
/// Extracts the WHERE clause from a given query.
pub fn extract_where_clause(query: &str) -> String {
    let query_string = query.to_string();
    let query_ready = query_string.replace(';', "");
    if let Some(where_pos) = query_ready.to_uppercase().find("WHERE") {
        let condition = &query_ready[where_pos + 5..];
        condition.trim().to_string()
    } else {
        String::new()
    }
}
/// Extracts values enclosed within single quotes from a given condition string
pub fn extract_values_from_condition(condition: &str) -> Vec<String> {
    let mut values = Vec::new();
    //condición está vacía, retornar vector vacío
    if condition.is_empty() {
        return values;
    }
    // extraer valores entre comillas simples
    let mut inside_quotes = false;
    let mut current_value = String::new();

    for c in condition.chars() {
        match c {
            '\'' if inside_quotes => {
                values.push(current_value.clone());
                current_value.clear();
                inside_quotes = false;
            }
            '\'' if !inside_quotes => {
                inside_quotes = true;
            }
            _ if inside_quotes => {
                current_value.push(c);
            }
            _ => {}
        }
    }
    values
}
/// Takes a string representing CSV data and splits it into
/// headers and rows. Each line is split by commas, and the last row is removed
pub fn parse_data(data: &str) -> (Vec<&str>, Vec<Vec<&str>>) {
    let lines: Vec<&str> = data.split('\n').collect();
    let headers: Vec<&str> = lines[0].split(',').collect();

    let mut rows: Vec<Vec<&str>> = lines[1..]
        .iter()
        .map(|line| line.split(',').collect())
        .collect();

    rows.pop();
    (headers, rows)
}

/// Extracts the table name from a query, retrieves its partition keys
/// from metadata, and extracts the corresponding values based on the columns in the query
pub fn extract_values_insert(query: &str, table_type: i32) -> GenericResult<String> {
    let table_name = extract_table_name(query).ok_or_else(|| {
        Box::new(ErrorCql::InvalidSyntax) as Box<dyn std::error::Error + Send + Sync>
    })?;

    let partition_keys = read_partition_keys(&table_name, table_type)?;

    let values = extract_values_from_query(query).ok_or_else(|| {
        Box::new(ErrorCql::InvalidSyntax) as Box<dyn std::error::Error + Send + Sync>
    })?;

    let columns = extract_columns_from_query(query).ok_or_else(|| {
        Box::new(ErrorCql::InvalidSyntax) as Box<dyn std::error::Error + Send + Sync>
    })?;
    let column_value_map: HashMap<String, String> = columns.into_iter().zip(values).collect();
    let partition_values: Vec<String> = partition_keys
        .iter()
        .map(|key| {
            column_value_map.get(key).cloned().ok_or_else(|| {
                Box::new(ErrorCql::InvalidColumn) as Box<dyn std::error::Error + Send + Sync>
            })
        })
        .collect::<Result<Vec<String>, _>>()?;

    Ok(partition_values.join("/"))
}

/// Extracts table name from query, supporting INSERT, SELECT, and UPDATE statements.
pub fn extract_table_name(query: &str) -> Option<String> {
    let upper_query = query.to_uppercase();

    if let Some(into_pos) = upper_query.find("INTO") {
        let start = into_pos + 4;
        let end = query[start..]
            .find('(')
            .map(|pos| start + pos)
            .or_else(|| query[start..].find(' ').map(|pos| start + pos))
            .unwrap_or(query.len());

        return Some(query[start..end].trim().to_string());
    }

    if let Some(from_pos) = upper_query.find("FROM") {
        let start = from_pos + 4;
        let end = query[start..]
            .find("WHERE")
            .map(|pos| start + pos)
            .or_else(|| query[start..].find(';').map(|pos| start + pos))
            .unwrap_or(query.len()); // Final de la línea si no hay "WHERE" ni ";"

        return Some(query[start..end].trim().to_string());
    }

    if let Some(update_pos) = upper_query.find("UPDATE") {
        let start = update_pos + 6;
        let end = query[start..]
            .find("SET")
            .map(|pos| start + pos)
            .or_else(|| query[start..].find(' ').map(|pos| start + pos))
            .unwrap_or(query.len());

        return Some(query[start..end].trim().to_string());
    }

    None
}

/// Reads partition keys from table metadata file based on table type (origin/destiny/flight_number).
pub fn read_partition_keys(table_name: &str, table_type: i32) -> GenericResult<Vec<String>> {
    let metadata_path = if table_type == 0 {
        Path::new("tablas")
            .join("metadata")
            .join(format!("{}Origen.meta", table_name))
    } else if table_type == 1 {
        Path::new("tablas")
            .join("metadata")
            .join(format!("{}Destino.meta", table_name))
    } else {
        Path::new("tablas")
            .join("metadata")
            .join(format!("{}.meta", table_name))
    };

    let contents = fs::read_to_string(metadata_path).map_err(|_| {
        Box::new(ErrorCql::InvalidTable) as Box<dyn std::error::Error + Send + Sync>
    })?;

    for line in contents.lines() {
        if let Some(stripped) = line.strip_prefix("partition_keys:") {
            return Ok(stripped.split(',').map(|s| s.trim().to_string()).collect());
        }
    }

    Err(Box::new(ErrorCql::InvalidTable) as Box<dyn std::error::Error + Send + Sync>)
}

fn extract_values_from_query(query: &str) -> Option<Vec<String>> {
    if let Some(values_pos) = query.to_uppercase().find("VALUES") {
        let values_section = &query[values_pos..];
        if let Some(start_pos) = values_section.find('(') {
            if let Some(end_pos) = values_section.find(')') {
                let values_str = &values_section[start_pos + 1..end_pos];
                return Some(
                    values_str
                        .split(',')
                        .map(|v| v.trim().trim_matches('\'').to_string())
                        .collect(),
                );
            }
        }
    }
    None
}

/// Extracts values from INSERT query for specified columns, maintaining column order
/// and handling quoted strings.
pub fn parse_values_from_insert(query: &str, columns: &[&str]) -> Vec<String> {
    let mut values = Vec::new();
    if let Some(values_start) = query.find("VALUES") {
        let values_str = &query[values_start..];
        if let Some(open_paren) = values_str.find('(') {
            if let Some(close_paren) = values_str.find(')') {
                let values_content = &values_str[open_paren + 1..close_paren];
                let all_values: Vec<&str> = values_content
                    .split(',')
                    .map(|s| s.trim().trim_matches('\''))
                    .collect();

                let column_indices: Vec<usize> = columns
                    .iter()
                    .filter_map(|&col| {
                        let col_start = query[..values_start].find(col)?;
                        let mut count = 0;
                        for c in query[..col_start].chars() {
                            if c == ',' {
                                count += 1;
                            }
                        }
                        Some(count)
                    })
                    .collect();
                for idx in column_indices {
                    if idx < all_values.len() {
                        values.push(all_values[idx].to_string());
                    }
                }
            }
        }
    }
    values
}

fn extract_columns_from_query(query: &str) -> Option<Vec<String>> {
    let start = query.find('(')?;
    let values_pos = query.to_uppercase().find("VALUES")?;
    let end = query[..values_pos].rfind(')')?;

    let columns_str = &query[start + 1..end];
    Some(
        columns_str
            .split(',')
            .map(|c| c.trim().to_string())
            .collect(),
    )
}

/// Returns unique combinations of column value and date from CSV data for tracking flight changes.
pub fn extract_unique_column_values(
    csv_data: &str,
    column_name: &str,
) -> HashSet<(String, String)> {
    let mut unique_values = HashSet::new();
    let mut lines = csv_data.lines();

    let headers: Vec<String> = lines
        .next()
        .unwrap_or("")
        .split(',')
        .map(|h| h.trim().to_lowercase())
        .collect();
    let normalized_column_name = column_name.trim().to_lowercase();
    let column_index = headers
        .iter()
        .position(|header| header == &normalized_column_name);
    let date_index = headers.iter().position(|header| header == "date");
    if let (Some(index), Some(date_idx)) = (column_index, date_index) {
        for line in lines {
            let values: Vec<&str> = line.split(',').map(|v| v.trim()).collect();

            if let (Some(value), Some(date)) = (values.get(index), values.get(date_idx)) {
                if !value.is_empty() && !date.is_empty() {
                    unique_values.insert((value.to_string(), date.to_string()));
                }
            }
        }
    } else {
        println!(
            "Column '{}' or 'date' not found in headers: {:?}",
            column_name, headers
        );
    }

    unique_values
}

/// Converts DELETE or UPDATE queries into equivalent SELECT queries for data retrieval.
pub fn query_to_select(query: &str) -> String {
    let trimmed_query = query.trim_start().to_uppercase();
    if trimmed_query.starts_with("DELETE") {
        if let Some(from_part) = trimmed_query.find("FROM") {
            let after_from = &query[from_part..];
            return format!("SELECT * {}", after_from);
        }
    }
    // Handle UPDATE queries
    else if trimmed_query.starts_with("UPDATE") {
        if let Some(set_part) = trimmed_query.find("SET") {
            let table_name_end = set_part; // The end index of 'SET'
            let table_name = &query[7..table_name_end].trim(); // 'UPDATE ' is 7 chars long
            if let Some(where_part) = trimmed_query.find("WHERE") {
                let where_clause = &query[where_part..];
                return format!("SELECT * FROM {} {}", table_name, where_clause);
            } else {
                return query.to_string();
            }
        }
    }
    query.to_string()
}

/// Removes protocol headers and null characters from flight data records.
pub fn clear_data(input: &str) -> String {
    let start = input
        .find("flight_number,status,origin,destiny,date,last_updated")
        .or_else(|| {
            input.find("flight_number,fuel,speed,coordenates,origin,destiny,date,last_updated")
        })
        .unwrap_or_default();
    let mut result = input[start..].to_string();
    result = result.replace('\0', "");
    result
}

/// Extracts and assigns table type from message parts in replication and query messages.
pub fn read_table_type(message_type: &str, parts: &[&str], table_type: &mut i32) {
    if message_type == "REPLICATE" || message_type == "QUERY" {
        match parts.last() {
            Some(last_element) => {
                *table_type = last_element.parse().expect("Cannot convert to i32")
            }
            None => println!("No table_type"),
        }
    }
}

/// Checks if a specific file exists given the folder path.
pub fn file_exists_in_folder(folder_path: &str, file_name: &str) -> bool {
    let file_path = Path::new(folder_path).join(file_name);
    file_path.exists()
}

/// Separates CSV data into headers and records, skipping any protocol metadata.
/// Processed results are used for record reconciliation.
pub fn parse_header_and_data(
    primary_data: &str,
) -> io::Result<(Vec<&str>, HashMap<String, Record>)> {
    let lines: Vec<&str> = primary_data.lines().collect();
    if lines.is_empty() {
        return Ok((Vec::new(), HashMap::new()));
    }

    let header_parts: Vec<&str> = lines[0].split(',').collect();
    let headers_start = header_parts
        .iter()
        .position(|&h| h == "QUERY_RESULT")
        .map(|pos| pos + 1)
        .unwrap_or(0);
    let headers = header_parts[headers_start..].to_vec();
    let mut records = HashMap::new();
    println!("DESDE EL REPAIR, RECORD: {:?}", records);
    parse_records(primary_data, &mut records)?;

    Ok((headers, records))
}

// UNIT TESTS
#[cfg(test)]
mod test {
    use super::*;

    #[test]
    fn test_unit_parse_delete() {
        let mut input = vec![
            "".to_string(),
            "lib/src/cql/tablas".to_string(),
            "DELETE FROM person WHERE place_of_birth='Houston' OR place_of_birth='San Francisco';"
                .to_string(),
        ];
        let query = parser(&mut input);

        match query {
            Ok(query) => match query {
                QueryCql::Delete(delete_query) => {
                    assert_eq!(
                        delete_query.where_condition,
                        "place_of_birth = 'Houston' OR place_of_birth = 'San Francisco'"
                            .to_string()
                    );
                    assert_eq!(
                        delete_query.path,
                        "lib/src/cql/tablas/person.csv".to_string()
                    )
                }
                _ => println!(""),
            },
            Err(e) => {
                eprintln!("{}", e);
            }
        }
    }

    #[test]
    fn test_unit_parse_path() {
        let mut input = vec![
        "".to_string(),
        "lib/src/cql/tablas".to_string(),
        "INSERT INTO ordenes (id, id_cliente, producto, cantidad) VALUES (111, 6, 'Laptop', 3);"
            .to_string(),
    ];
        let query = parser(&mut input);

        match query {
            Ok(query) => match query {
                QueryCql::Insert(insert_query) => {
                    assert_eq!(
                        insert_query.path,
                        "lib/src/cql/tablas/ordenes.csv".to_string()
                    )
                }
                _ => println!(""),
            },
            Err(e) => {
                eprintln!("{}", e);
            }
        }
    }

    #[test]
    fn test_unit_parse_insert() {
        let mut input = vec![
        "".to_string(),
        "lib/src/cql/tablas".to_string(),
        "INSERT INTO ordenes (id, id_cliente, producto, cantidad) VALUES (111, 6, 'Laptop', 3);"
            .to_string(),
    ];
        let query = parser(&mut input);

        match query {
            Ok(query) => match query {
                QueryCql::Insert(insert_query) => {
                    assert_eq!(
                        insert_query.into,
                        vec![
                            "id".to_string(),
                            "id_cliente".to_string(),
                            "producto".to_string(),
                            "cantidad".to_string()
                        ]
                    );
                    assert_eq!(
                        insert_query.values,
                        vec![vec![
                            "111".to_string(),
                            "6".to_string(),
                            "'Laptop'".to_string(),
                            "3".to_string()
                        ]]
                    )
                }
                _ => println!(""),
            },
            Err(e) => {
                eprintln!("{}", e);
            }
        }
    }

    #[test]
    fn test_unit_parse_columns() {
        let mut input = vec![
            "".to_string(),
            "lib/src/cql/tablas".to_string(),
            "SELECT id, producto, id_cliente FROM ordenes WHERE cantidad > 1;".to_string(),
        ];
        let query = parser(&mut input);
        match query {
            Ok(query) => match query {
                QueryCql::Select(select_query) => {
                    assert_eq!(
                        select_query.columns,
                        [
                            "id".to_string(),
                            "producto".to_string(),
                            "id_cliente".to_string()
                        ]
                    )
                }
                _ => println!(""),
            },
            Err(e) => {
                eprintln!("{}", e);
            }
        }
    }

    #[test]
    fn test_unit_parse_conditions() {
        let mut input = vec![
        "".to_string(),
        "lib/src/cql/tablas".to_string(),
        "SELECT id, producto, id_cliente FROM ordenes WHERE cantidad > 1 ORDER BY cantidad DESC;"
            .to_string(),
    ];
        let query = parser(&mut input);
        match query {
            Ok(query) => match query {
                QueryCql::Select(select_query) => {
                    assert_eq!(select_query.where_condition, "cantidad  >  1".to_string());
                    assert_eq!(
                        select_query.order_by,
                        Some(vec![("cantidad".to_string(), true)])
                    );
                }
                _ => println!(""),
            },
            Err(e) => {
                eprintln!("{}", e);
            }
        }
    }
    #[test]
    fn test_unit_parse_update() {
        let mut input = vec![
            "".to_string(),
            "lib/src/cql/tablas".to_string(),
            "UPDATE clientes SET email = 'mrodriguez@hotmail.com' WHERE id = 4;".to_string(),
        ];
        let query = parser(&mut input);

        match query {
            Ok(query) => match query {
                QueryCql::Update(update_query) => {
                    assert_eq!(
                        update_query.set,
                        vec!["email = mrodriguez@hotmail.com".to_string()]
                    );
                    assert_eq!(update_query.where_condition, "id  =  4".to_string())
                }
                _ => println!(""),
            },
            Err(e) => {
                eprintln!("{}", e);
            }
        }
    }

    #[test]
    fn test_unit_parse_select() {
        let mut input = vec![
            "".to_string(),
            "lib/src/cql/tablas".to_string(),
            "SELECT id, producto, id_cliente FROM ordenes WHERE cantidad > 1 ORDER BY cantidad DESC;".to_string(),
        ];

        let expected_select = SelectCql {
            columns: vec![
                "id".to_string(),
                "producto".to_string(),
                "id_cliente".to_string(),
            ],
            path: "lib/src/cql/tablas/ordenes.csv".to_string(),
            where_condition: "cantidad  >  1".to_string(),
            order_by: Some(vec![("cantidad".to_string(), true)]),
        };
        let query = parser(&mut input);

        match query {
            Ok(query) => match query {
                QueryCql::Select(select_query) => {
                    assert_eq!(expected_select, select_query)
                }
                _ => println!(""),
            },
            Err(e) => {
                eprintln!("{}", e);
            }
        }
    }
}
