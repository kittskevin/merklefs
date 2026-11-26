//! Content-addressed trigram search index (`MKTG` v1), sound `regex-syntax` query planner,
//! and lock-free Delta-Map-aware search engine (`merklefs candidates` & `merklefs grep`).

pub mod builder;
pub mod engine;
pub mod error;
pub mod format;
pub mod planner;

pub use builder::{build_trigram_index, IndexBuildStats};
pub use engine::{
    diff_dir_trees, normalize_prefix, path_matches_prefix, CandidateItem, CandidatesResult,
    GrepMatch, GrepResult, SearchEngine, SearchStats, TrigramIndexCache,
};
pub use error::IndexError;
pub use format::{
    read_merkle_file_bytes, read_tree_entry_bytes, resolve_merkle_file_entry,
    sniff_merkle_file_is_binary, validate_canonical_rel_path, verify_doc_table_against_tree,
    walk_merkle_files_metadata, DocInput, DocRef, TreeFileEntry, TrigramEntry, TrigramHeader,
    ValidatedTrigramIndex, BINARY_SNIFF_BYTES, DEFAULT_MAX_INDEXED_FILE_BYTES, DOC_FLAG_BINARY,
    DOC_FLAG_CHUNKED, DOC_FLAG_INLINE, DOC_FLAG_TOO_LARGE, MAX_INDEX_BYTES, MAX_INDEX_DOCS,
    TG_FLAG_ASCII_LOWER, TRIGRAM_HEADER_LEN, TRIGRAM_MAGIC, TRIGRAM_VERSION,
};
pub use planner::{
    compile_query, eval_plan, extract_unique_trigrams_ascii_lower, QueryPlan, SearchOptions,
};
