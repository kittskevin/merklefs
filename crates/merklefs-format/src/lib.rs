//! Frozen canonical binary formats and strict zero-copy validators for `merklefs`.
//!
//! This crate has zero OS/filesystem dependencies so the exact same wire format and
//! validator invariants apply across Phase 1 userspace, future Phase 2 FUSE-BPF/kernel
//! implementations, and cross-platform frontends.

pub mod dir_shard;
pub mod error;
pub mod extent;
pub mod hash;
pub mod prolly;

pub use dir_shard::{
    validate_entry_name, DirEntryInput, DirEntryRef, DirShardBuilder, EntryKind, ValidatedShard,
    CHUNK_THRESHOLD_BYTES, DIR_ENTRY_LEN, DIR_HEADER_LEN, DIR_SHARD_MAGIC, ENTRY_FLAG_CHUNKED,
    ENTRY_FLAG_INLINE, FORMAT_VERSION, INLINE_MAX_BYTES, MAX_NAMESPACE_DEPTH, MAX_ROUTING_DEPTH,
    MAX_SHARD_BYTES, SHARD_FLAG_RADIX_INTERNAL,
};
pub use error::FormatError;
pub use extent::{
    ExtentShardBuilder, ValidatedExtent, DEFAULT_CHUNK_SIZE, EXTENT_HEADER_LEN,
    EXTENT_SHARD_MAGIC, MAX_CHUNK_SIZE, MAX_EXTENT_CHUNKS, MAX_EXTENT_SHARD_BYTES, MIN_CHUNK_SIZE,
};
pub use hash::{
    hash_blob, hash_dir_shard, hash_extent_shard, hash_trigram_index, Domain, DomainHasher,
    Hash256,
};
pub use prolly::{
    build_prolly_dir, lookup_prolly_dir, update_prolly_dir, ProllyCursor, ShardLoader, ShardSink,
    MAX_LEAF_ENTRIES, MIN_LEAF_ENTRIES,
};
