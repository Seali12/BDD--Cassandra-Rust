//!
//! Errors types for rustic Sql.
//!
//! This module contains an enum to represent four type of errors.
//! "Invalid syntax", "Invalid column", "Invalid table" and a generic error "Error".
//! It implements fmt::Display.
//!
//! (Example INVALID_TABLE: Couldn't found the table).

use std::error::Error;
use std::fmt;

#[derive(Debug)]
/// Enum to represent the required errors.
pub enum ErrorCql {
    InvalidTable,
    InvalidColumn,
    InvalidSyntax,
    ExistingTable,
    ExistingFlight,
    Error,
}

impl fmt::Display for ErrorCql {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::InvalidTable => write!(f, "INVALID_TABLE: Couldn't found the table"),
            Self::InvalidColumn => write!(f, "INVALID_COLUMN: Couldn't found the column/s"),
            Self::InvalidSyntax => write!(
                f,
                "INVALID_SYNTAX: Wrong query syntax or wrong input(ruta <consulta>)"
            ),
            Self::ExistingTable => write!(
                f,
                "TABLE_ALREADY_EXIST: Attempt to create a table which already exists"
            ),
            Self::Error => write!(
                f,
                "ERROR: Something fail during the program(maybe reading file), unexpected error"
            ),
            Self::ExistingFlight => write!(
                f,
                "FLIGHT_ALREADY_EXIST: Attempt to create a flight which already exists"
            ),
        }
    }
}

impl Error for ErrorCql {}

/// Type of error.
pub type SqlError = Box<dyn Error + Send + Sync + 'static>;
/// Generic type to handle the error or result.
pub type GenericResult<T> = Result<T, SqlError>;
