//! Execute any kinf of query.
//!
//! This module contains a function to execute a select, insert, update or delete query.
//! Using pattern matching execute the correct query
//!

use crate::cql::delete_query::execute_delete_query;
use crate::cql::errors::GenericResult;
use crate::cql::insert_query::execute_insert_query;
use crate::cql::parser::QueryCql;
use crate::cql::select_query::execute_select_query;
use crate::cql::update_query::execute_update_query;
use std::io::Write;

/// Returns a GenericResult after execute a query.
///
/// Match the kind of query received and execute it
/// Then it returns the result of execute that query or an ErrorSql
///
pub fn execute_query<W: Write>(query: QueryCql, output_buffer: &mut W) -> GenericResult<String> {
    match query {
        QueryCql::Select(select_query) => {
            let result = execute_select_query(select_query, output_buffer)?;
            Ok(result)
        },
        QueryCql::Update(update_query) => {
            execute_update_query(update_query)?;
            Ok("Update executed successfully".to_string())
        },
        QueryCql::Insert(insert_query) => {
            execute_insert_query(insert_query)?;
            Ok("Insert executed successfully".to_string())
        },
        QueryCql::Delete(delete_query) => {
            execute_delete_query(delete_query)?;
            Ok("Delete executed successfully".to_string())
        },
    }
}
