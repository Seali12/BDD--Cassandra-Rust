//! Where condition from Sql abstraction.
//!
//! This module contains functions and enum to handle a WHERE condition from Slq.
//! Provides an abstraction over a condition. It's composed by column, operator and value
//! It also contains boolean operators, AND, OR, NOT.
//!
//! (Example column=value OR column>value).

use crate::cql::errors::{ErrorCql, GenericResult};
use std::error::Error;
#[derive(Debug, PartialEq)]

/// Enum that represent a WHERE Condition from Sql. It contains a Comparison(coulumn,op,value) and boolean operators.
pub enum Condition {
    /// Represent  what is going to be evaluated and compared.
    Comparison {
        column: String,
        operator: String,
        value: String,
    },
    /// Represent a boolean logic AND with both arms of a condition.
    And(Box<Condition>, Box<Condition>),
    /// Represent a boolean logic OR with both arms of a condition.
    Or(Box<Condition>, Box<Condition>),
    /// Represent a boolean logic NOT with the negated condition.
    Not(Box<Condition>),
}

// Implement methods for Condition.
impl Condition {
    /// Method that receives the table headers and records, checks the condition, and evaluates it.
    /// If the condition involves `And`, `Or`, or `Not`, it recursively calls itself to evaluate the condition with the logical operator
    /// (for example, product='Laptop').
    pub fn evaluate(&self, headers: &[&str], record: &[&str]) -> GenericResult<bool> {
        match self {
            Condition::Comparison {
                column,
                operator,
                value,
            } => evaluate_simple_cond(headers, column, record, operator, value),
            Condition::And(cond1, cond2) => {
                if !cond1.evaluate(headers, record)? {
                    return Ok(false);
                }
                cond2.evaluate(headers, record)
            }
            Condition::Or(cond1, cond2) => {
                if cond1.evaluate(headers, record)? {
                    return Ok(true);
                }
                cond2.evaluate(headers, record)
            }
            Condition::Not(cond) => {
                if cond.evaluate(headers, record)? {
                    return Ok(false);
                }
                Ok(true)
            }
        }
    }
}

fn evaluate_simple_cond(
    headers: &[&str],
    column: &str,
    record: &[&str],
    operator: &str,
    value: &str,
) -> Result<bool, Box<dyn Error + Send + Sync>> {
    if let Some(index) = headers.iter().position(|&h| h == column) {
        if let Some(column_value) = record.get(index) {
            return evaluate_cond(column_value, operator, value, headers, record);
        }
    }
    Ok(false)
}

fn evaluate_cond(
    column_value: &str,
    operator: &str,
    target_value: &str,
    headers: &[&str],
    record: &[&str],
) -> GenericResult<bool> {
    // ahora me fijo si la comparación es entre dos columnas
    let target_value = if let Some(target_index) = headers.iter().position(|&h| h == target_value) {
        //intenta acceder al valor del registro
        record.get(target_index).ok_or(ErrorCql::InvalidColumn)?
    } else {
        //se trata de un valor literal
        target_value
    };

    match operator {
        "=" => Ok(column_value == target_value),
        "<" => Ok(column_value.parse::<i64>().unwrap_or(i64::MAX)
            < target_value.parse::<i64>().unwrap_or(i64::MAX)),
        ">" => Ok(column_value.parse::<i64>().unwrap_or(i64::MAX)
            > target_value.parse::<i64>().unwrap_or(i64::MAX)),
        "<=" => Ok(column_value.parse::<i64>().unwrap_or(i64::MAX)
            <= target_value.parse::<i64>().unwrap_or(i64::MAX)),
        ">=" => Ok(column_value.parse::<i64>().unwrap_or(i64::MAX)
            >= target_value.parse::<i64>().unwrap_or(i64::MAX)),
        _ => Err(ErrorCql::InvalidSyntax.into()),
    }
}

fn precedence(op: &str) -> i32 {
    match op {
        "NOT" => 3,
        "AND" => 2,
        "OR" => 1,
        _ => 0,
    }
}

fn apply_logic<'a>(
    i: &mut usize,
    tokens: &[&'a str],
    operators: &mut Vec<&'a str>,
    output: &mut Vec<Condition>,
    headers: &[&str],
) -> GenericResult<()> {
    while *i < tokens.len() {
        match tokens[*i] {
            "AND" | "OR" | "NOT" => {
                handle_operator(operators, tokens, i, output)?;
                operators.push(tokens[*i]);
            } // por si vienen ()
            "(" => {
                operators.push("(");
            }
            ")" => {
                while let Some(top_op) = operators.pop() {
                    if top_op == "(" {
                        break;
                    }
                    apply_operator(&mut vec![top_op], output)?;
                }
            }
            _ => {
                load_condition(tokens, i, output, headers)?;
                *i += 2;
            }
        }
        *i += 1;
    }
    Ok(())
}

fn load_condition(
    tokens: &[&str],
    i: &mut usize,
    output: &mut Vec<Condition>,
    headers: &[&str],
) -> Result<(), Box<dyn Error + Send + Sync>> {
    let (column, operator, mut value) = split(tokens, i)?;
    multiple_words_value(&mut value, i, tokens, headers)?;
    output.push(Condition::Comparison {
        column,
        operator,
        value,
    });
    Ok(())
}

fn handle_operator(
    operators: &mut Vec<&str>,
    tokens: &[&str],
    i: &mut usize,
    output: &mut Vec<Condition>,
) -> Result<(), Box<dyn Error + Send + Sync>> {
    while let Some(top_op) = operators.last() {
        if precedence(top_op) >= precedence(tokens[*i]) {
            apply_operator(operators, output)?;
        } else {
            break;
        }
    }
    Ok(())
}

fn tokenizer(condition: &str) -> Vec<String> {
    let mut tokens = Vec::new();
    let mut current_token = String::new();
    let chars = condition.chars().peekable(); // para poder ir mirando carácter a carácter

    build_token(chars, &mut current_token, &mut tokens); // recorro cada caracter

    if !current_token.is_empty() {
        tokens.push(current_token);
    }
    tokens
}

fn build_token(
    mut chars: std::iter::Peekable<std::str::Chars<'_>>,
    current_token: &mut String,
    tokens: &mut Vec<String>,
) {
    while let Some(&c) = chars.peek() {
        match c {
            //miro caracter a caracter, límites son un espacio ' ' o los paréntesis ().
            ' ' => {
                if !current_token.is_empty() {
                    // cargo los token cuando terminan sean por un espacio o parentesis
                    tokens.push(current_token.to_string());
                    *current_token = String::new();
                }
                chars.next();
            }
            '(' | ')' => {
                if !current_token.is_empty() {
                    tokens.push(current_token.to_string());
                    *current_token = String::new();
                }
                tokens.push(c.to_string());
                chars.next();
            }
            _ => {
                current_token.push(c);
                chars.next();
            }
        }
    }
}

fn apply_operator(operators: &mut Vec<&str>, output: &mut Vec<Condition>) -> GenericResult<()> {
    if let Some(op) = operators.pop() {
        // me fijo que operador es y llamo al operador correspondiente
        if op == "NOT" {
            if let Some(condition) = output.pop() {
                output.push(Condition::Not(Box::new(condition)));
            } else {
                return Err(ErrorCql::InvalidSyntax.into());
            }
        } else if let (Some(right), Some(left)) = (output.pop(), output.pop()) {
            let condition = match op {
                "AND" => Condition::And(Box::new(left), Box::new(right)),
                "OR" => Condition::Or(Box::new(left), Box::new(right)),
                _ => return Err(ErrorCql::InvalidSyntax.into()),
            };
            output.push(condition);
        } else {
            return Err(ErrorCql::InvalidSyntax.into());
        }
    }
    Ok(())
}

fn multiple_words_value(
    // para valores como 'San Francisco', interpreto las ''
    value: &mut String,
    i: &mut usize,
    tokens: &[&str],
    headers: &[&str],
) -> Result<(), Box<dyn Error + Send + Sync>> {
    valid_col_value(headers, value)?;
    if value.starts_with('\'') {
        while !value.ends_with('\'') && *i + 3 < tokens.len() {
            // chequeo las comillas simples, esto por si vienen valores separados por espacios
            *i += 1;
            value.push(' ');
            value.push_str(tokens.get(*i + 2).ok_or(ErrorCql::InvalidSyntax)?);
        }
        *value = value.trim_matches('\'').to_string();
    };
    Ok(())
}
// si tengo una columna como valor para comparar me fijo que sea valida
fn valid_col_value(headers: &[&str], value: &str) -> GenericResult<()> {
    if is_column(value) && !headers.contains(&value) {
        return Err(ErrorCql::InvalidColumn.into());
    }
    Ok(())
}

// split homemade para separar la condicion columna , op, valor
fn split(
    tokens: &[&str],
    i: &mut usize,
) -> Result<(String, String, String), Box<dyn Error + Send + Sync>> {
    // separo en columna, el operador logico y el valor en si
    let column: String = (*tokens[*i]).to_string();
    let operator = tokens
        .get(*i + 1)
        .ok_or(ErrorCql::InvalidSyntax)?
        .to_string();
    let value = tokens
        .get(*i + 2)
        .ok_or(ErrorCql::InvalidSyntax)?
        .to_string();
    Ok((column, operator, value))
}

/// Returns an already evaluated Condition.
///
/// Parses the entire `WHERE` condition with boolean logic, breaking it down into words.
/// Receives a string that represents the complete condition.
/// It then applies boolean logic with its precedence rules.
/// It also tokenize the full where condition, then use this tokens to evaluate conditions with ().
/// Finally, it executes the operator itself by performing the comparison.
///
/// If any part of the condition is wrong, it returns a "invalid syntax" error.
///
pub fn where_condition(condition: &str, headers: &[&str]) -> GenericResult<Condition> {
    let tokens = tokenizer(condition);
    let tokens: Vec<&str> = tokens.iter().map(AsRef::as_ref).collect();
    let mut output = Vec::new();
    let mut operators: Vec<&str> = Vec::new();
    let mut i = 0;

    apply_logic(&mut i, &tokens, &mut operators, &mut output, headers)?;

    while !operators.is_empty() {
        apply_operator(&mut operators, &mut output)?;
    }
    output.pop().ok_or_else(|| ErrorCql::InvalidSyntax.into())
}

/// Returns Ok(()) or "Invalid column" error
///
/// Funcion que recibe la coindicion y los headers de la tabla
/// luego devuelve si las columnas enviadas en la condicion del where, teniendo en cuenta
/// toda la logica booleana(and,or,not), son validas.
/// Si alguna columna no es valida devuelve el error invalid column.
///
pub fn validate_condition_columns(condition: &Condition, headers: &[&str]) -> GenericResult<()> {
    match condition {
        Condition::Comparison { column, .. } => {
            if !headers.contains(&column.as_str()) {
                // me fijo si la columa existe
                return Err(ErrorCql::InvalidColumn.into());
            }
        }
        Condition::And(left, right) | Condition::Or(left, right) => {
            validate_condition_columns(left, headers)?;
            validate_condition_columns(right, headers)?;
        }
        Condition::Not(cond) => {
            validate_condition_columns(cond, headers)?;
        }
    }
    Ok(())
}

// para ver si el valor es un literal un num o una columna
fn is_column(value: &str) -> bool {
    if value.contains('\'') {
        return false;
    }
    if value.parse::<i32>().is_ok() {
        return false;
    }
    true
}

#[cfg(test)]
mod test {
    use super::*;

    #[test]
    fn test_unit_evaluate_condition_true() -> std::io::Result<()> {
        let headers = vec!["id", "nombre"];
        let column = "id".to_string();
        let operator = "=".to_string();
        let value = "3".to_string();
        let record = vec!["3", "marcos"];

        let result = evaluate_simple_cond(&headers, &column, &record, &operator, &value);
        match result {
            Ok(result_output) => {
                assert!(result_output);
            }
            Err(_) => {}
        }

        Ok(())
    }

    #[test]
    fn test_unit_evaluate_condition_false() -> std::io::Result<()> {
        let headers = vec!["id", "nombre"];
        let column = "nombre".to_string();
        let operator = "=".to_string();
        let value = "pablo".to_string();
        let record = vec!["3", "marcos"];

        let result = evaluate_simple_cond(&headers, &column, &record, &operator, &value);
        match result {
            Ok(result_output) => {
                assert!(!result_output);
            }
            Err(_) => {}
        }

        Ok(())
    }

    #[test]
    fn test_unit_simple_condition() -> std::io::Result<()> {
        let condition_expected = Condition::Comparison {
            column: String::from("id"),
            operator: String::from(">"),
            value: String::from("3"),
        };

        let result = where_condition(&"id > 3", &vec!["id"]);

        match result {
            Ok(condition) => {
                assert_eq!(condition_expected, condition);
            }
            Err(_) => {}
        }

        Ok(())
    }

    #[test]
    fn test_unit_complex_condition() -> std::io::Result<()> {
        let condition_expected = Condition::Or(
            Box::new(Condition::And(
                Box::new(Condition::Comparison {
                    column: String::from("id"),
                    operator: String::from(">"),
                    value: String::from("3"),
                }),
                Box::new(Condition::Comparison {
                    column: String::from("nombre"),
                    operator: String::from("="),
                    value: String::from("Pablo"),
                }),
            )),
            Box::new(Condition::Comparison {
                column: String::from("edad"),
                operator: String::from("="),
                value: String::from("10"),
            }),
        );

        let result = where_condition(
            &"id > 3 AND nombre = 'Pablo' OR edad = 10",
            &vec!["id, nombre, edad"],
        );
        match result {
            Ok(condition) => {
                assert_eq!(condition_expected, condition);
            }
            Err(_) => {}
        }

        Ok(())
    }

    #[test]
    fn test_unit_and_condition() -> std::io::Result<()> {
        let condition_expected = Condition::And(
            Box::new(Condition::Comparison {
                column: String::from("id"),
                operator: String::from(">"),
                value: String::from("3"),
            }),
            Box::new(Condition::Comparison {
                column: String::from("nombre"),
                operator: String::from("="),
                value: String::from("Pablo"),
            }),
        );

        let result = where_condition(&"id > 3 AND nombre = 'Pablo'", &vec!["id, nombre, edad"]);
        match result {
            Ok(condition) => {
                assert_eq!(condition_expected, condition);
            }
            Err(_) => {}
        }

        Ok(())
    }

    #[test]
    fn test_unit_or_condition() -> std::io::Result<()> {
        let condition_expected = Condition::Or(
            Box::new(Condition::Comparison {
                column: String::from("id"),
                operator: String::from(">"),
                value: String::from("3"),
            }),
            Box::new(Condition::Comparison {
                column: String::from("nombre"),
                operator: String::from("="),
                value: String::from("Pablo"),
            }),
        );

        let result = where_condition(&"id > 3 OR nombre = 'Pablo'", &vec!["id, nombre, edad"]);
        match result {
            Ok(condition) => {
                assert_eq!(condition_expected, condition);
            }
            Err(_) => {}
        }

        Ok(())
    }

    #[test]
    fn test_unit_tokenizer() -> std::io::Result<()> {
        let expected_tokens = vec![
            String::from("id"),
            String::from(">"),
            String::from("3"),
            String::from("AND"),
            String::from("nombre"),
            String::from("="),
            String::from("'Pablo'"),
            String::from("OR"),
            String::from("edad"),
            String::from("="),
            String::from("10"),
        ];

        let tokens = tokenizer(&"id > 3 AND nombre = 'Pablo' OR edad = 10");
        assert_eq!(expected_tokens, tokens);

        Ok(())
    }

    #[test]
    fn test_unit_column_validation() -> std::io::Result<()> {
        let condition = Condition::Or(
            Box::new(Condition::And(
                Box::new(Condition::Comparison {
                    column: String::from("id"),
                    operator: String::from(">"),
                    value: String::from("3"),
                }),
                Box::new(Condition::Comparison {
                    column: String::from("nombre"),
                    operator: String::from("="),
                    value: String::from("Pablo"),
                }),
            )),
            Box::new(Condition::Comparison {
                column: String::from("edad"),
                operator: String::from("="),
                value: String::from("10"),
            }),
        );
        let headers: Vec<&str> = vec!["id", "nombre", "edad"];
        assert!(validate_condition_columns(&condition, &headers).is_ok());

        Ok(())
    }
}
