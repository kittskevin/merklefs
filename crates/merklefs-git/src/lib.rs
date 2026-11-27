//! Zero-checkout, SHA-1-verified direct Git object-store to `merklefs` `DirShard` adapter.

pub mod cache;
pub mod error;
pub mod ingest;

pub use error::GitIngestError;
pub use ingest::{
    ingest_git_rev, is_forbidden_dot_git, GitIngestOptions, GitIngestReport, MtimePolicy,
    SubmoduleMode, SymlinkPolicy, CONVERTER_VERSION, DEFAULT_MAX_BLOB_BYTES,
    DEFAULT_MAX_DIR_ENTRIES, DEFAULT_MAX_TOTAL_FILES, DEFAULT_MAX_TREE_BYTES,
};
