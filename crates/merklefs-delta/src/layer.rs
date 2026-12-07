//! Active mutable `DeltaLayer`, strictly immutable point-in-time `FrozenLayer`,
//! and atomic `RebasePlan` applied by `ADVANCE_BASE`.

use std::collections::{HashMap, HashSet};
use std::fs::File;
use std::path::PathBuf;
use std::sync::Arc;

use merklefs_format::{Hash256, ValidatedExtent, ValidatedShard};

use crate::types::{InodeAttrs, InodeId};

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum DeltaEntry {
    /// Entry created, copied-up, modified, or renamed in this layer.
    Present(InodeId),
    /// Entry explicitly hides a lower-layer (`frozen` or `base_shard`) name.
    Whiteout,
    /// Dynamically bound or swapped immutable subtree root.
    SubtreeBind { ino: InodeId, shard_id: Hash256 },
}

/// Live mutable overlay layer (single source of truth for `opaque_dirs`).
#[derive(Debug, Default, Clone)]
pub struct DeltaLayer {
    pub entries: HashMap<(InodeId, Vec<u8>), DeltaEntry>,
    pub opaque_dirs: HashSet<InodeId>,
    pub dirty_inodes: HashSet<InodeId>,
}

impl DeltaLayer {
    pub fn is_empty(&self) -> bool {
        self.entries.is_empty() && self.opaque_dirs.is_empty() && self.dirty_inodes.is_empty()
    }
}

/// Immutable point-in-time representation of a single inode captured at `SNAPSHOT` seal.
/// Completely decoupled from live mutable `InodeRecord`s!
#[derive(Debug)]
pub enum FrozenInode {
    FileScratch {
        /// Private `FICLONE`d file never exposed to live writers.
        clone_file: Arc<File>,
        clone_path: PathBuf,
        attrs: InodeAttrs,
    },
    FileBaseBlob {
        content_id: Hash256,
        attrs: InodeAttrs,
    },
    FileBaseInline {
        shard: Arc<ValidatedShard>,
        inline_off: u32,
        size: u32,
        content_id: Hash256,
        attrs: InodeAttrs,
    },
    FileChunked {
        base_extent: Arc<ValidatedExtent>,
        /// Private `FICLONE`d dirty chunk clones.
        dirty_chunks: HashMap<u32, (Arc<File>, PathBuf)>,
        logical_size: u64,
        base_valid_len: u64,
        attrs: InodeAttrs,
    },
    Dir {
        base_shard: Option<Hash256>,
        attrs: InodeAttrs,
    },
    Symlink {
        target: Arc<[u8]>,
        attrs: InodeAttrs,
    },
}

/// Immutable sealed delta layer owned exclusively by an in-flight `SNAPSHOT` job.
/// Drops its private frozen clone files cleanly when the final `Arc<FrozenLayer>` drops.
#[derive(Debug)]
pub struct FrozenLayer {
    pub base_epoch: u64,
    pub frozen_gen: u64,
    pub base_root: Hash256,
    pub entries: HashMap<(InodeId, Vec<u8>), DeltaEntry>,
    pub opaque_dirs: HashSet<InodeId>,
    pub dirty_inodes: HashSet<InodeId>,
    pub frozen_inodes: HashMap<InodeId, FrozenInode>,
    pub parent_of: HashMap<InodeId, (InodeId, Vec<u8>)>,
    pub unlinked: HashSet<InodeId>,
}

impl Drop for FrozenLayer {
    fn drop(&mut self) {
        for fi in self.frozen_inodes.values() {
            match fi {
                FrozenInode::FileScratch { clone_path, .. } => {
                    let _ = std::fs::remove_file(clone_path);
                }
                FrozenInode::FileChunked { dirty_chunks, .. } => {
                    for (_, p) in dirty_chunks.values() {
                        let _ = std::fs::remove_file(p);
                    }
                }
                _ => {}
            }
        }
    }
}

/// Result of promoting a dirty file into the immutable base during `SNAPSHOT`.
#[derive(Debug, Clone)]
pub enum PromotedFileTarget {
    BaseBlob {
        content_id: Hash256,
        size: u64,
        attrs: InodeAttrs,
    },
    BaseInline {
        shard: Arc<ValidatedShard>,
        inline_off: u32,
        size: u32,
        content_id: Hash256,
        attrs: InodeAttrs,
    },
    Chunked {
        extent: Arc<ValidatedExtent>,
        attrs: InodeAttrs,
    },
}

/// Atomic commit plan returned by `materialize_snapshot` and applied by `ADVANCE_BASE`.
/// Preserves exact `st_ino` across promotion and keeps post-seal `active` edits intact.
#[derive(Debug)]
pub struct RebasePlan {
    pub base_epoch: u64,
    pub frozen_gen: u64,
    pub new_base_root: Hash256,
    /// Path-copied directories: `dir_ino -> new canonical shard_id`.
    pub dir_rebases: HashMap<InodeId, Hash256>,
    /// Promoted files: `file_ino -> new immutable CAS/inline/extent backing`.
    pub file_rebases: HashMap<InodeId, PromotedFileTarget>,
    /// Reachable `(parent_ino, name) -> ino` bindings from `frozen` retained in the
    /// mount's instantiated dentry cache so subsequent lookups hit the exact same `InodeId`.
    pub retained_bindings: Vec<(InodeId, Vec<u8>, InodeId)>,
    /// Deleted `(parent_ino, name)` entries from `frozen` to evict from instantiated dentry cache.
    pub removed_bindings: Vec<(InodeId, Vec<u8>)>,
    pub changed_files: usize,
}
