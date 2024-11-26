//! Module for managing accounts
//! 
use std::{io, vec::IntoIter};

use crate::{
    csv::csv_parse_line,
    permissions::Permissions,
    serializables::{load_serializable, DeserializationError, Serializable},
};

/// Struct for managing accounts
/// contain a user password and the typ of permission
#[derive(Debug, Clone, PartialEq)]
pub struct Account {
    pub user: String,
    pub pass: String,
    pub permissions: Permissions,
}

impl Account {
    /// validate if the user_input and password_input matches
    /// with the one of the many accounts
    pub fn matches(&self, user: &str, pass: &str) -> bool {
        self.user == user && self.pass == pass
    }
    /// Deserialize the data from the file
    pub fn load(path_file: &str) -> Result<Vec<Account>, io::Error> {
        load_serializable(path_file)
    }
}

impl Serializable for Account {
    fn serialize(&self) -> Vec<u8> {
        format!("{},{},{}", self.user, self.pass, self.permissions).into()
    }

    fn deserialize(data: &[u8]) -> Result<Self, DeserializationError>
    where
        Self: Sized,
    {
        let line: String =
            String::from_utf8(data.to_vec()).map_err(|_| DeserializationError::InvalidData)?;
        let mut parameters: IntoIter<String> = csv_parse_line(line.as_str()).into_iter();
        let user: String = parameters
            .next()
            .ok_or(DeserializationError::MissingField)?;

        let pass: String = parameters
            .next()
            .ok_or(DeserializationError::MissingField)?;
        let permissions_str: String = parameters
            .next()
            .ok_or(DeserializationError::MissingField)?;

        Ok(Account {
            user: user.to_string(),
            pass: pass.to_string(),
            permissions: Permissions::from_string(&permissions_str),
        })
    }
}

/// Add user and password to the body in the message
pub fn add_user_and_password_if_existent(
    user: &Option<String>,
    body: &mut Vec<u8>,
    password: &Option<String>,
) {
    if let Some(user_query) = user {
        body.push(b'|');
        body.extend_from_slice(user_query.as_bytes());
    }
    if let Some(pass_query) = password {
        body.push(b'|');
        body.extend_from_slice(pass_query.as_bytes());
    }
}

#[cfg(test)]
mod tests {
    use std::{borrow::Cow, io};

    use crate::{
        account::Account,
        permissions::Permissions,
        serializables::{DeserializationError, Serializable},
    };

    #[test]
    fn assert_account_matches_user_and_password() {
        let account: Account = Account {
            user: "prueba".to_string(),
            pass: "prueba1234".to_string(),
            permissions: Permissions::None,
        };

        assert!(account.matches("prueba", "prueba1234"));
    }

    #[test]
    fn assert_account_does_not_match_user_and_password() {
        let account: Account = Account {
            user: "prueba".to_string(),
            pass: "prueba1234".to_string(),
            permissions: Permissions::None,
        };

        assert!(!account.matches("prueba", "prueba1235"));
    }

    /*
    #[test]
    fn assert_accounts_are_loaded_correctly() {
        let account1: Account = Account {
            user: "admin".to_string(),
            pass: "admin1234".to_string(),
            permissions: Permissions::Write,
        };
        let account2: Account = Account {
            user: "nacho".to_string(),
            pass: "nacho1234".to_string(),
            permissions: Permissions::Read,
        };
        let account3: Account = Account {
            user: "lucas".to_string(),
            pass: "lucas1234".to_string(),
            permissions: Permissions::Read,
        };
        let account4: Account = Account {
            user: "licha".to_string(),
            pass: "licha1234".to_string(),
            permissions: Permissions::Read,
        };
        let account5: Account = Account {
            user: "rodo".to_string(),
            pass: "rodo1234".to_string(),
            permissions: Permissions::Read,
        };

        let accounts: Vec<Account> = Account::load("../files/accounts.txt").unwrap();

        assert_eq!(
            accounts,
            vec![account1, account2, account3, account4, account5]
        );
    }
    */

    #[test]
    fn assert_accounts_are_not_loaded_with_non_existing_file() {
        let accounts: Result<Vec<Account>, io::Error> = Account::load("../files/acouts.txt");

        assert!(accounts.is_err());

        let error: io::Error = accounts.unwrap_err();

        assert_eq!(error.kind(), io::ErrorKind::NotFound);
    }

    /*
    #[test]
    fn assert_accounts_are_not_loaded_with_file_with_invalid_accounts_format() {
        let accounts: Result<Vec<Account>, io::Error> =
            Account::load("../files/invalid_accounts.txt");

        assert!(accounts.is_err());

        let error: io::Error = accounts.unwrap_err();

        assert_eq!(error.kind(), io::ErrorKind::InvalidData);
        assert_eq!(error.to_string(), "Error deserializing data");
    }
    */
    #[test]
    fn assert_account_serialization_is_done_correctly() {
        let account: Account = Account {
            user: "prueba".to_string(),
            pass: "prueba1234".to_string(),
            permissions: Permissions::Write,
        };

        let serialized_account: Vec<u8> = account.serialize();

        let translated_account: Cow<'_, str> = String::from_utf8_lossy(&serialized_account);

        assert_eq!(translated_account, "prueba,prueba1234,write".to_string());
    }

    #[test]
    fn assert_account_deserialization_is_done_correctly() {
        let string_account: &str = "prueba,prueba1234,write";

        let binary_string_account: &[u8] = string_account.as_bytes();

        let deserialized_account: Account = Account::deserialize(binary_string_account).unwrap();

        assert_eq!(
            deserialized_account,
            Account {
                user: "prueba".to_string(),
                pass: "prueba1234".to_string(),
                permissions: Permissions::Write
            }
        );
    }

    #[test]
    fn assert_account_deserialization_with_invalid_string_does_not_create_account() {
        let string_account: &str = "hola-prueba/invalido";

        let binary_string_account: &[u8] = string_account.as_bytes();

        let deserialized_account: Result<Account, DeserializationError> =
            Account::deserialize(binary_string_account);

        assert!(deserialized_account.is_err());

        let error: DeserializationError = deserialized_account.unwrap_err();

        assert_eq!(error.to_string(), "Missing Field");
    }

    #[test]
    fn assert_account_deserialization_with_incomplete_string_does_not_create_account() {
        let string_account: &str = "prueba,read";

        let binary_string_account: &[u8] = string_account.as_bytes();

        let deserialized_account: Result<Account, DeserializationError> =
            Account::deserialize(binary_string_account);

        assert!(deserialized_account.is_err());

        let error: DeserializationError = deserialized_account.unwrap_err();

        assert_eq!(error.to_string(), "Missing Field");
    }
}
