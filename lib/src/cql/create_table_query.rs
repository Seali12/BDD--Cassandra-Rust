//! Representation of the CQL `CREATE TABLE` command.
//! This module provides functionality to parse the `CREATE TABLE` query,
//! verify table existence, and create the table along with its metadata if it doesn't already exist.
//! The created table includes primary keys, clustering keys, and is assigned unique identifiers
//! for each node in a distributed system.

use crate::cql::errors::{ErrorCql, GenericResult};
use crate::utils_node::initialize_replicators;
use ::std::sync::{Arc, Mutex};
use std::collections::HashMap;
use std::error::Error;
use std::fs::{self, File};
use std::io::Write;
use std::path::Path;

type ColumnParseResult = (Vec<Column>, Vec<String>, Vec<String>, Vec<String>);

/// Represents a column in the table schema.
#[derive(Debug)]
pub struct Column {
    /// Column name
    name: String,
    /// Columna type(String, bool, etc)
    _column_type: String,
}

/// Represents a `CREATE TABLE` query parsed from a CQL statement.
/// This struct includes the table path, name, columns, partition keys, and clustering keys.

#[derive(Debug)]
pub struct CreateTableCql {
    pub path: String,
    pub table_name: String,
    pub columns: Vec<Column>,
    pub partition_keys: Vec<String>,
    pub clustering_keys: Vec<String>,
}

fn table_exists(table_name: &str) -> bool {
    let metadata_path = Path::new("tablas")
        .join("metadata")
        .join(format!("{}.meta", table_name));
    metadata_path.exists()
}

fn parse_column_definition(column_def: &str) -> GenericResult<Column> {
    let parts: Vec<&str> = column_def.split_whitespace().collect();
    if parts.len() < 2 {
        return Err(ErrorCql::InvalidSyntax.into());
    }

    Ok(Column {
        name: parts[0].to_string(),
        _column_type: parts[1].to_string(),
    })
}

/// Parses a `CREATE TABLE` CQL query into a `CreateTableCql` struct.
///
/// This function processes the syntax, validates primary and clustering keys, and constructs
/// a `CreateTableCql` structure representing the parsed query.
///
pub fn parse_create_table(query: &str) -> GenericResult<CreateTableCql> {
    let query = query.trim().trim_matches(';');
    let open_paren_pos = query.find('(').ok_or(ErrorCql::InvalidSyntax)?;
    let table_declaration = &query[..open_paren_pos];
    let table_name = table_declaration
        .strip_prefix("CREATE TABLE")
        .ok_or(ErrorCql::InvalidSyntax)?
        .trim()
        .to_string();

    let (paren_count, column_defs_end) = count_parts(query, open_paren_pos);
    if paren_count != 0 {
        return Err(ErrorCql::InvalidSyntax.into());
    }

    let (columns, partition_keys, clustering_keys, column_names) =
        parse_columns(query, open_paren_pos, column_defs_end)?;
    for key in &clustering_keys {
        if !column_names.contains(key) {
            return Err(ErrorCql::InvalidColumn.into());
        }
    }
    //limitarlo al usuaruio a que no pueda definir el last_updated
    //validate_column_names(&columns)?;
    Ok(CreateTableCql {
        path: format!("src/cql/tablas/{}.csv", table_name),
        table_name,
        columns,
        partition_keys,
        clustering_keys,
    })
}

fn count_parts(query: &str, open_paren_pos: usize) -> (i32, usize) {
    let mut paren_count = 0;
    let mut column_defs_end = 0;
    for (i, c) in query[open_paren_pos..].chars().enumerate() {
        match c {
            '(' => paren_count += 1,
            ')' => {
                paren_count -= 1;
                if paren_count == 0 {
                    column_defs_end = open_paren_pos + i;
                    break;
                }
            }
            _ => continue,
        }
    }
    (paren_count, column_defs_end)
}

fn parse_columns(
    query: &str,
    open_paren_pos: usize,
    column_defs_end: usize,
) -> Result<ColumnParseResult, Box<dyn Error + Send + Sync>> {
    let column_defs = &query[open_paren_pos + 1..column_defs_end].trim();
    let mut columns = Vec::new();
    let mut partition_keys = Vec::new();
    let mut clustering_keys = Vec::new();

    for def in split_outside_parentheses(column_defs) {
        let def = def.trim();
        if def.to_uppercase().starts_with("PRIMARY KEY") {
            let (part_keys, clust_keys) = parse_primary_key(def)?;
            partition_keys = part_keys;
            clustering_keys = clust_keys;
        } else {
            columns.push(parse_column_definition(def)?);
        }
    }

    columns.push(Column {
        name: "last_updated".to_string(),
        _column_type: "timestamp".to_string(),
    });

    let column_names: Vec<String> = columns.iter().map(|c| c.name.clone()).collect();
    for key in &partition_keys {
        if !column_names.contains(key) {
            return Err(ErrorCql::InvalidColumn.into());
        }
    }
    Ok((columns, partition_keys, clustering_keys, column_names))
}

// function to split by commas while respecting parentheses
fn split_outside_parentheses(s: &str) -> Vec<String> {
    let mut result = Vec::new();
    let mut current = String::new();
    let mut paren_count = 0;

    for c in s.chars() {
        match c {
            '(' => {
                paren_count += 1;
                current.push(c);
            }
            ')' => {
                paren_count -= 1;
                current.push(c);
            }
            ',' if paren_count == 0 => {
                if !current.is_empty() {
                    result.push(current.trim().to_string());
                    current = String::new();
                }
            }
            _ => current.push(c),
        }
    }
    if !current.is_empty() {
        result.push(current.trim().to_string());
    }

    result
}

fn parse_primary_key(key_def: &str) -> GenericResult<(Vec<String>, Vec<String>)> {
    // elimina la keyword PRIMARY KEY
    let key_content = key_def
        .trim()
        .strip_prefix("PRIMARY KEY")
        .ok_or(ErrorCql::InvalidSyntax)?
        .trim();

    // se eliminan unicamente los () mas lejanos (no los que nos interesan para la partition key compuesta)
    let key_content = if key_content.starts_with('(') && key_content.ends_with(')') {
        &key_content[1..key_content.len() - 1]
    } else {
        return Err(ErrorCql::InvalidSyntax.into());
    };
    // si es compuesta (osea hay mas de una partition key)
    if key_content.starts_with('(') {
        parse_keys(key_content)
    } else {
        // SI es simple
        let keys: Vec<String> = key_content
            .split(',')
            .map(|s| s.trim().to_string())
            .collect();

        if keys.is_empty() {
            return Err(ErrorCql::InvalidSyntax.into());
        }

        Ok((vec![keys[0].clone()], keys[1..].to_vec()))
    }
}

fn parse_keys(
    key_content: &str,
) -> Result<(Vec<String>, Vec<String>), Box<dyn Error + Send + Sync>> {
    let partition_part = key_content
        .trim()
        .trim_start_matches('(')
        .split(')')
        .next()
        .ok_or(ErrorCql::InvalidSyntax)?;

    let partition_keys: Vec<String> = partition_part // partition keys
        .split(',')
        .map(|s| s.trim().to_string())
        .collect();

    let clustering_part = key_content // clustering keys (todo lo que esta despues del ")" y la ",")
        .split(')')
        .nth(1)
        .ok_or(ErrorCql::InvalidSyntax)?
        .trim()
        .trim_start_matches(',');

    let clustering_keys: Vec<String> = clustering_part
        .split(',')
        .map(|s| s.trim().to_string())
        .filter(|s| !s.is_empty())
        .collect();
    Ok((partition_keys, clustering_keys))
}

/// Executes the `CREATE TABLE` command by creating necessary files and metadata for the table.
///
/// If the table already exists, an error is returned. Otherwise, it creates metadata, paths for
/// replicators, and initializes table files for each node in a distributed system.
///
pub fn execute_create_table(
    create: CreateTableCql,
    nodes: &Arc<Mutex<usize>>,
    nodes_i: &Arc<Mutex<Vec<String>>>,
) -> GenericResult<()> {
    if table_exists(&create.table_name) {
        return Err(Box::new(ErrorCql::ExistingTable) as Box<dyn std::error::Error + Send + Sync>);
    }
    let metadata_dir = Path::new("tablas").join("metadata"); // crear directorio metadata si no existe
    fs::create_dir_all(&metadata_dir)?;
    let metadata_path: std::path::PathBuf =
        metadata_dir.join(format!("{}.meta", create.table_name)); // archivo metadata para esta tabla
    let mut metadata_file = File::create(metadata_path)?;
    writeln!(
        metadata_file,
        "partition_keys:{}",
        create.partition_keys.join(",")
    )?;
    writeln!(
        metadata_file,
        "clustering_keys:{}",
        create.clustering_keys.join(",")
    )?;

    let replicators = initialize_replicators(nodes, nodes_i);
    add_id_to_new_table(replicators, create, nodes, nodes_i)?;
    Ok(())
}

fn add_id_to_new_table(
    replicators: HashMap<String, Vec<String>>,
    create: CreateTableCql,
    nodes: &Arc<Mutex<usize>>,
    nodes_i: &Arc<Mutex<Vec<String>>>,
) -> Result<(), Box<dyn Error + Send + Sync>> {
    let nodes_count = nodes.lock().expect("Failed to lock nodes count");
    let nodes_inactive = nodes_i.lock().expect("Failed to lock inactive nodes count");

    for node_num in 1..=*nodes_count {
        if !nodes_inactive.contains(&node_num.to_string()) {
            let node_id = node_num.to_string();
            println!("REPLICATORS PARA CREATE TABLE: {:?}", replicators);
            println!("ID QUE BUSCA EN REP: {:?}", node_id);
            let replicator_ids = replicators.get(&node_id).ok_or(ErrorCql::Error)?;
            let base_path = Path::new("tablas").join(format!("nodo{}", node_id));
            fs::create_dir_all(&base_path)?;
            // crear las tres tablas en el mismo directorio
            let table_ids = std::iter::once(node_id.clone()).chain(replicator_ids.iter().cloned());

            for table_id in table_ids {
                let table_name = format!("{}{}.csv", create.table_name, table_id);
                let full_path = base_path.join(&table_name);

                // se escriben los headers
                let mut file = File::create(&full_path)?;
                let mut headers: Vec<String> =
                    create.columns.iter().map(|col| col.name.clone()).collect();

                if !headers.contains(&"last_updated".to_string()) {
                    headers.push("last_updated".to_string());
                }

                writeln!(file, "{}", headers.join(","))?;
            }
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_parse_create_table_simple() -> GenericResult<()> {
        let query = "CREATE TABLE sales (
            year int,
            month int,
            day int,
            sale_id int,
            amount decimal,
            PRIMARY KEY ((year, month, day), sale_id)
        );";

        let result = parse_create_table(query)?;

        assert_eq!(result.table_name, "sales");
        assert_eq!(result.partition_keys, vec!["year", "month", "day"]);
        assert_eq!(result.clustering_keys, vec!["sale_id"]);
        assert_eq!(result.columns.len(), 6);

        Ok(())
    }

    #[test]
    fn test_parse_create_table_blog() -> GenericResult<()> {
        let query = "CREATE TABLE blog_posts (
            author_id text,
            post_id id,
            post_date timestamp,
            title text,
            content text,
            PRIMARY KEY (author_id, post_date, post_id)
        );";

        let result = parse_create_table(query)?;

        assert_eq!(result.table_name, "blog_posts");
        assert_eq!(result.partition_keys, vec!["author_id"]);
        assert_eq!(result.clustering_keys, vec!["post_date", "post_id"]);
        assert_eq!(result.columns.len(), 6);

        Ok(())
    }

    #[test]
    fn test_invalid_primary_key() {
        let query = "CREATE TABLE test (
            id int,
            name text,
            PRIMARY KEY (invalid_column)
        );";

        assert!(parse_create_table(query).is_err());
    }
}
