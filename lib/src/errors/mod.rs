use std::{error::Error, fmt};

/// Tipo de error
pub type SqlError = Box<dyn Error + Send + Sync + 'static>;

/// Tipo genérico para manejar el error o resultado
pub type GenericResult<T> = Result<T, SqlError>;

/// Tipos de errores de SQL Rústico
///
/// Ejemplo: INVALID_TABLE (No se pudo encontrar la tabla)
#[derive(Debug)]
pub enum ErrorCql {
    InvalidTable,
    InvalidColumn,
    InvalidSyntax,
    Error,
}

impl fmt::Display for ErrorCql {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::InvalidTable => write!(f, "INVALID_TABLE: Couldn't find the table"),
            Self::InvalidColumn => write!(f, "INVALID_COLUMN: Couldn't find the column/s"),
            Self::InvalidSyntax => write!(
                f,
                "INVALID_SYNTAX: Wrong query syntax or wrong input (path <query>)"
            ),
            Self::Error => write!(
                f,
                "ERROR: Something failed during the execution (maybe reading file), unexpected error"
            ),
        }
    }
}

impl Error for ErrorCql {}
