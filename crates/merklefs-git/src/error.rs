//! Categorized error types for `merklefs-git` (never leaks raw host file contents).

use merklefs_cas::CasError;
use merklefs_format::FormatError;
use merklefs_index::IndexError;
use thiserror::Error;

#[derive(Debug, Error)]
pub enum GitIngestError {
    #[error("unsafe or invalid git directory: {0}")]
    UnsafeGitDir(&'static str),

    #[error("unsupported git repository configuration: {0}")]
    UnsupportedRepoConfig(&'static str),

    #[error("revision not found or invalid: {0}")]
    RevNotFound(String),

    #[error("missing git object {0}")]
    MissingObject(String),

    #[error("git object SHA-1 verification failed (corrupt or collision) for {0}")]
    ObjectIntegrityFailure(String),

    #[error("git object kind mismatch for {oid}: expected {expected}, got {actual}")]
    ObjectKindMismatch {
        oid: String,
        expected: &'static str,
        actual: &'static str,
    },

    #[error("git tree cycle detected at {0}")]
    TreeCycle(String),

    #[error("git tree depth exceeded frozen MAX_NAMESPACE_DEPTH ({0})")]
    DepthExceeded(usize),

    #[error("ingest limit exceeded: {0}")]
    LimitExceeded(&'static str),

    #[error("forbidden or invalid tree entry name: {0}")]
    ForbiddenName(&'static str),

    #[error("duplicate tree entry name")]
    DuplicateEntry,

    #[error("unsupported git tree entry mode: {0:#o}")]
    UnsupportedMode(u32),

    #[error("submodule gitlink rejected by policy")]
    SubmoduleRejected,

    #[error("invalid or unsafe symlink target: {0}")]
    InvalidSymlink(&'static str),

    #[error("git ODB error: {0}")]
    Odb(String),

    #[error("CAS error: {0}")]
    Cas(#[from] CasError),

    #[error("format error: {0}")]
    Format(#[from] FormatError),

    #[error("index error: {0}")]
    Index(#[from] IndexError),

    #[error("I/O error: {0}")]
    Io(#[from] std::io::Error),
}
