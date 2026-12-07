//! Core inode identity, portable attributes, and backing states for `merklefs-delta`.

use std::collections::HashMap;
use std::fs::File;
use std::path::PathBuf;
use std::sync::Arc;
use std::time::{SystemTime, UNIX_EPOCH};

use merklefs_format::{EntryKind, Hash256, ValidatedExtent, ValidatedShard};

pub type InodeId = u64;

pub const ROOT_INO: InodeId = 1;
/// High bit distinguishes newly created synthetic inodes from deterministic base inodes.
pub const SYNTHETIC_INO_BIT: u64 = 1u64 << 63;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct InodeAttrs {
    pub kind: EntryKind,
    pub mode: u32,
    pub size: u64,
    pub mtime_ns: i64,
    pub nlink: u32,
}

impl InodeAttrs {
    pub fn now_ns() -> i64 {
        SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .map(|d| d.as_nanos() as i64)
            .unwrap_or(0)
    }

    pub fn dir(mode: u32, mtime_ns: i64) -> Self {
        Self {
            kind: EntryKind::Dir,
            mode: mode & 0o7777,
            size: 0,
            mtime_ns,
            nlink: 2,
        }
    }

    pub fn file(mode: u32, size: u64, mtime_ns: i64) -> Self {
        Self {
            kind: EntryKind::File,
            mode: mode & 0o7777,
            size,
            mtime_ns,
            nlink: 1,
        }
    }

    pub fn symlink(len: u64, mtime_ns: i64) -> Self {
        Self {
            kind: EntryKind::Symlink,
            mode: 0o777,
            size: len,
            mtime_ns,
            nlink: 1,
        }
    }
}

/// Backing storage for a regular file inode (portable, zero FUSE coupling).
#[derive(Debug, Clone)]
pub enum FileBacking {
    /// Immutable base blob stored in the shared NVMe CAS.
    BaseBlob { content_id: Hash256, size: u64 },
    /// Immutable tiny file stored inline inside a pinned `ValidatedShard`.
    BaseInline {
        shard: Arc<ValidatedShard>,
        inline_off: u32,
        size: u32,
        content_id: Hash256,
    },
    /// Large sparse/chunked file: unmodified chunks read from CAS via `base_extent`;
    /// only written 4 MiB chunks are copied up into `dirty_chunks`.
    Chunked {
        base_extent: Arc<ValidatedExtent>,
        dirty_chunks: HashMap<u32, (Arc<File>, PathBuf)>,
        logical_size: u64,
        /// Monotonically non-increasing high-water byte offset in `base_extent` that has not
        /// been truncated away. Any clean base byte at offset `>= base_valid_len` is `0x00`.
        base_valid_len: u64,
    },
    /// Mutable single-file CoW scratch backing (owned `Arc<File>` so unlinked open fds stay valid).
    DirtyScratch {
        file: Arc<File>,
        scratch_path: PathBuf,
        generation: u64,
    },
}

#[derive(Debug, Clone)]
pub enum InodeState {
    File {
        backing: FileBacking,
        attrs: InodeAttrs,
        meta_dirty: bool,
    },
    Dir {
        base_shard: Option<Hash256>,
        attrs: InodeAttrs,
        meta_dirty: bool,
    },
    Symlink {
        target: Arc<[u8]>,
        attrs: InodeAttrs,
    },
}

impl InodeState {
    pub fn kind(&self) -> EntryKind {
        match self {
            InodeState::File { .. } => EntryKind::File,
            InodeState::Dir { .. } => EntryKind::Dir,
            InodeState::Symlink { .. } => EntryKind::Symlink,
        }
    }

    pub fn attrs(&self) -> InodeAttrs {
        match self {
            InodeState::File { attrs, .. }
            | InodeState::Dir { attrs, .. }
            | InodeState::Symlink { attrs, .. } => *attrs,
        }
    }

    pub fn attrs_mut(&mut self) -> &mut InodeAttrs {
        match self {
            InodeState::File { attrs, .. }
            | InodeState::Dir { attrs, .. }
            | InodeState::Symlink { attrs, .. } => attrs,
        }
    }
}

/// Live per-inode record separating dentry visibility from kernel/handle lifetime.
#[derive(Debug)]
pub struct InodeRecord {
    pub ino: InodeId,
    pub state: InodeState,
    pub nlookup: u64,
    pub open_handles: u64,
    pub unlinked: bool,
}

impl InodeRecord {
    pub fn new(ino: InodeId, state: InodeState) -> Self {
        Self {
            ino,
            state,
            nlookup: 0,
            open_handles: 0,
            unlinked: false,
        }
    }

    pub fn live_attrs(&self) -> InodeAttrs {
        match &self.state {
            InodeState::File {
                backing: FileBacking::DirtyScratch { file, .. },
                attrs,
                ..
            } => {
                let mut a = *attrs;
                if let Ok(meta) = file.metadata() {
                    a.size = meta.len();
                }
                a
            }
            InodeState::File {
                backing: FileBacking::Chunked { logical_size, .. },
                attrs,
                ..
            } => {
                let mut a = *attrs;
                a.size = *logical_size;
                a
            }
            _ => self.state.attrs(),
        }
    }
}
