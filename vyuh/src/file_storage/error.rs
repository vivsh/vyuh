use std::path::PathBuf;

use thiserror::Error;

#[derive(Debug, Error)]
pub enum FileStorageError {
    /// The destination already existed when an atomic create was attempted.
    #[error("a stored object already exists at the destination key")]
    AlreadyExists,
    /// The selected store is not registered.
    #[error("unknown file store '{name}'")]
    UnknownStore { name: String },
    /// Invalid prefix or page size.
    #[error("invalid storage listing: {reason}")]
    InvalidList { reason: &'static str },
    /// Malformed cursor or one issued for a different query.
    #[error("invalid storage cursor; restart the listing")]
    InvalidCursor,
    /// Backend cannot perform the operation with the requested semantics.
    #[error("store '{store}' does not support {operation}: {reason}")]
    Unsupported {
        store: String,
        operation: &'static str,
        reason: &'static str,
    },
    #[error("file storage does not permit this operation")]
    StorageAccess,
    #[error("object store unavailable or object changed during delivery")]
    Upstream,
    #[error("invalid download filename or response header")]
    InvalidDisposition,
    /// A response media type was invalid, unsafe as a header, or a wildcard.
    #[error("expected a concrete media type for the download")]
    InvalidContentType,
    #[error("invalid storage name '{name}': {reason}")]
    InvalidName { name: String, reason: String },

    #[error("file storage is not configured")]
    NotConfigured,

    #[error("file storage path escapes storage root: {0}")]
    EscapesRoot(PathBuf),

    #[error("I/O error: {0}")]
    Io(#[from] std::io::Error),
}

impl From<FileStorageError> for crate::Error {
    fn from(value: FileStorageError) -> Self {
        match value {
            FileStorageError::AlreadyExists => crate::Error::conflict("File already exists"),
            FileStorageError::Upstream => crate::Error::unavailable("File storage unavailable"),
            FileStorageError::Io(ref e) if e.kind() == std::io::ErrorKind::NotFound => {
                crate::Error::not_found("File not found")
            }
            _ => crate::Error::other(value),
        }
    }
}
