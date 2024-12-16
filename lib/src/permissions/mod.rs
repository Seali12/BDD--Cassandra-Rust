//! This module contains the `Permissions` enum, which represents the permissions for a user, such as "read", "write"
use std::{fmt::Display, io};

use crate::protocols::native_protocol::{handle_error, Frame};

/// Represents the permissions for a user, such as "read", "write", or "none".
#[derive(Debug, Clone, PartialEq)]
pub enum Permissions {
    Write,
    Read,
    None,
}

impl Permissions {
    /// Converts a permission string to a corresponding `Permissions` variant.
    /// This function takes a string and maps it to the appropriate variant of `Permissions`.
    /// If the string doesn't match any predefined permission, it defaults to `Permissions::None`.
    /// Returns a corresponding `Permissions` variant.
    pub fn from_string(permission_str: &str) -> Self {
        match permission_str {
            "read" => Permissions::Read,
            "write" => Permissions::Write,
            _ => Permissions::None,
        }
    }

    /// Checks if the permission is `None`, indicating the user is not allowed to perform an operation.
    /// If the user's permission is `None`, it returns a `Forbidden` error frame. If the permission is
    /// not `None`, it returns `None`, meaning the user is allowed to proceed with the operation.
    pub fn error_permissions_are_none(&self) -> Option<io::Result<Frame>> {
        match self {
            Self::None => {
                println!("User is not allowed to do this operation");

                Some(Ok(handle_error("Forbidden operation")))
            }
            _ => None,
        }
    }

    /// Checks if the permission is not `Write`. If the permission is `Write`, the operation proceeds;
    /// otherwise, it returns a `Forbidden` error frame.
    pub fn error_permissions_are_not_write(&self) -> Option<io::Result<Frame>> {
        match self {
            Self::Write => None,
            _ => {
                println!("User is not allowed to do this operation");

                Some(Ok(handle_error("Forbidden operation")))
            }
        }
    }
}

impl Display for Permissions {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Permissions::Read => write!(f, "read"),
            Permissions::Write => write!(f, "write"),
            Permissions::None => write!(f, "none"),
        }
    }
}

#[cfg(test)]
mod tests {
    use crate::permissions::Permissions;

    #[test]
    fn assert_string_is_converted_to_permission_correctly() {
        assert_eq!(Permissions::from_string("read"), Permissions::Read);
        assert_eq!(Permissions::from_string("write"), Permissions::Write);
        assert_eq!(Permissions::from_string("none"), Permissions::None);
        assert_eq!(Permissions::from_string("prueba"), Permissions::None);
    }

    #[test]
    fn assert_permission_is_converted_to_string_correctly() {
        assert_eq!(Permissions::Read.to_string(), "read");
        assert_eq!(Permissions::Write.to_string(), "write");
        assert_eq!(Permissions::None.to_string(), "none");
    }
}
