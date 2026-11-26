use merklefs_format::{FormatError, Hash256};
use thiserror::Error;

#[derive(Debug, Error)]
pub enum CasError {
    #[error("object not found: {0}")]
    NotFound(Hash256),

    #[error("I/O error: {0}")]
    Io(#[from] std::io::Error),

    #[error("format validation failed: {0}")]
    Format(#[from] FormatError),

    #[error("content digest mismatch for {expected}: computed {actual}")]
    DigestMismatch { expected: Hash256, actual: Hash256 },

    #[error("single-flight fetch was cancelled or leader terminated abnormally")]
    Cancelled,

    #[error("remote fetch failed: {0}")]
    Remote(String),

    #[error("missing child object required for closure: {0}")]
    MissingChild(Hash256),

    #[error("invalid root pin name: {0}")]
    InvalidRootName(&'static str),

    #[error("root pin compare-and-swap conflict")]
    PinConflict,
}
