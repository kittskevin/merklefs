//! Error types for `merklefs-index`.

use merklefs_cas::CasError;
use merklefs_format::{FormatError, Hash256};
use merklefs_fs::FsError;
use thiserror::Error;

#[derive(Debug, Error)]
pub enum IndexError {
    #[error("invalid MKTG trigram index: {0}")]
    InvalidFormat(&'static str),

    #[error("MKTG index CRC32C mismatch: expected {expected:#010x}, got {actual:#010x}")]
    CrcMismatch { expected: u32, actual: u32 },

    #[error("MKTG index target_shard_id mismatch: expected {expected}, got {actual}")]
    TargetShardMismatch { expected: Hash256, actual: Hash256 },

    #[error("MKTG DocTable does not match Merkle DirShard tree: {0}")]
    DocTableMismatch(String),

    #[error("trigram index not found for root {0}")]
    IndexNotFound(Hash256),

    #[error("invalid regex pattern: {0}")]
    InvalidRegex(String),

    #[error("invalid path prefix: {0}")]
    InvalidPrefix(&'static str),

    #[error("CAS error: {0}")]
    Cas(#[from] CasError),

    #[error("format error: {0}")]
    Format(#[from] FormatError),

    #[error("FS error: {0}")]
    Fs(#[from] FsError),

    #[error("I/O error: {0}")]
    Io(#[from] std::io::Error),
}
