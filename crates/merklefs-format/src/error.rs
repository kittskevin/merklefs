use crate::hash::Hash256;
use thiserror::Error;

#[derive(Debug, Error, Clone, PartialEq, Eq)]
pub enum FormatError {
    #[error("buffer too short: got {got} bytes, need at least {min}")]
    TooShort { got: usize, min: usize },

    #[error("shard exceeds maximum size: {got} > {max}")]
    TooLarge { got: usize, max: usize },

    #[error("invalid magic bytes: expected {expected:?}, got {got:?}")]
    InvalidMagic { expected: [u8; 4], got: [u8; 4] },

    #[error("unsupported format version: {0}")]
    UnsupportedVersion(u16),

    #[error("unknown header or entry flags: {0:#x}")]
    UnknownFlags(u32),

    #[error("non-zero reserved bytes in header")]
    NonZeroReserved,

    #[error("total_len mismatch: header says {header}, buffer is {actual}")]
    LengthMismatch { header: usize, actual: usize },

    #[error("CRC32C mismatch: header={expected:#010x}, computed={actual:#010x}")]
    CrcMismatch { expected: u32, actual: u32 },

    #[error("BLAKE3 digest mismatch: expected {expected}, computed {actual}")]
    DigestMismatch { expected: Hash256, actual: Hash256 },

    #[error("invalid or non-canonical section layout: {0}")]
    InvalidLayout(&'static str),

    #[error("invalid entry kind: {0}")]
    InvalidKind(u8),

    #[error("invalid entry at index {index}: {reason}")]
    InvalidEntry { index: usize, reason: &'static str },

    #[error("entries not in strictly ascending raw-byte order at index {index}")]
    UnsortedOrDuplicateEntry { index: usize },

    #[error("prolly/routing tree exceeded max depth ({max})")]
    MaxDepthExceeded { max: usize },

    #[error("child shard key bounds violated parent separator")]
    ChildBoundsMismatch,

    #[error("invalid extent shard: {0}")]
    InvalidExtent(&'static str),

    #[error("file size mismatch: expected {expected}, extent header has {actual}")]
    FileSizeMismatch { expected: u64, actual: u64 },

    #[error("missing referenced shard {0}")]
    MissingShard(Hash256),

    #[error("invalid hex hash: {0}")]
    InvalidHex(&'static str),
}
