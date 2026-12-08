//! Repo-scoped (`dev`, `ino`), policy-fingerprinted binary memoization cache (`git-map/v1`).
//!
//! Cache entries are non-owning hints: every cache hit MUST acquire a `GcPinGuard` lease
//! and verify `CasStore::is_object_complete` before reusing the target object!

use std::fs::{self, OpenOptions};
use std::io::Write;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};

use merklefs_cas::{CasStore, ObjectKind};
use merklefs_format::Hash256;

const CTX_TREE_MAP_V1: &str = "merklefs.git_tree_map.v1";
const CTX_BLOB_MAP_V1: &str = "merklefs.git_blob_map.v1";

static TMP_SEQ: AtomicU64 = AtomicU64::new(1);

#[derive(Debug, Clone, Copy)]
pub struct RepoScope {
    pub dev: u64,
    pub ino: u64,
}

pub const TREE_CACHE_ENTRY_BYTES: usize = 80;

#[derive(Debug, Clone, Copy)]
pub struct TreeCacheEntry {
    pub shard_id: Hash256,
    pub expanded_files: u64,
    pub expanded_bytes: u64,
    pub max_tree_bytes: u64,
    pub max_dir_entries: u64,
    pub max_blob_bytes: u64,
    pub max_subtree_depth: u64,
}

#[derive(Debug, Clone, Copy)]
pub struct BlobCacheEntry {
    pub kind: ObjectKind, // Blob or ExtentShard
    pub target_id: Hash256,
    pub size: u64,
}

pub struct GitMapCache<'a> {
    cas: &'a CasStore,
    scope: RepoScope,
}

impl<'a> GitMapCache<'a> {
    pub fn new(cas: &'a CasStore, scope: RepoScope) -> Self {
        Self { cas, scope }
    }

    pub fn tree_key(
        &self,
        oid_bytes: &[u8],
        mtime_ns: i64,
        submodule_mode: u8,
        symlink_policy: u8,
        converter_version: u32,
    ) -> Hash256 {
        let mut h = blake3::Hasher::new_derive_key(CTX_TREE_MAP_V1);
        h.update(&self.scope.dev.to_le_bytes());
        h.update(&self.scope.ino.to_le_bytes());
        h.update(&[1u8]); // algo: SHA-1 = 1
        h.update(&[oid_bytes.len() as u8]);
        h.update(oid_bytes);
        h.update(&mtime_ns.to_le_bytes());
        h.update(&[submodule_mode, symlink_policy]);
        h.update(&converter_version.to_le_bytes());
        Hash256(*h.finalize().as_bytes())
    }

    pub fn blob_key(&self, oid_bytes: &[u8], converter_version: u32) -> Hash256 {
        let mut h = blake3::Hasher::new_derive_key(CTX_BLOB_MAP_V1);
        h.update(&self.scope.dev.to_le_bytes());
        h.update(&self.scope.ino.to_le_bytes());
        h.update(&[1u8]); // algo: SHA-1 = 1
        h.update(&[oid_bytes.len() as u8]);
        h.update(oid_bytes);
        h.update(&converter_version.to_le_bytes());
        Hash256(*h.finalize().as_bytes())
    }

    fn tree_path(&self, key: Hash256) -> PathBuf {
        let hex = key.to_hex();
        self.cas
            .root()
            .join("git-map")
            .join("v1")
            .join("trees")
            .join(&hex[0..2])
            .join(&hex[2..4])
            .join(format!("{hex}.map"))
    }

    fn blob_path(&self, key: Hash256) -> PathBuf {
        let hex = key.to_hex();
        self.cas
            .root()
            .join("git-map")
            .join("v1")
            .join("blobs")
            .join(&hex[0..2])
            .join(&hex[2..4])
            .join(format!("{hex}.map"))
    }

    pub fn get_tree(&self, key: Hash256) -> Option<TreeCacheEntry> {
        let bytes = fs::read(self.tree_path(key)).ok()?;
        if bytes.len() != TREE_CACHE_ENTRY_BYTES {
            return None;
        }
        Some(TreeCacheEntry {
            shard_id: Hash256(bytes[0..32].try_into().unwrap()),
            expanded_files: u64::from_le_bytes(bytes[32..40].try_into().unwrap()),
            expanded_bytes: u64::from_le_bytes(bytes[40..48].try_into().unwrap()),
            max_tree_bytes: u64::from_le_bytes(bytes[48..56].try_into().unwrap()),
            max_dir_entries: u64::from_le_bytes(bytes[56..64].try_into().unwrap()),
            max_blob_bytes: u64::from_le_bytes(bytes[64..72].try_into().unwrap()),
            max_subtree_depth: u64::from_le_bytes(bytes[72..80].try_into().unwrap()),
        })
    }

    pub fn put_tree(&self, key: Hash256, entry: TreeCacheEntry) {
        let mut buf = [0u8; TREE_CACHE_ENTRY_BYTES];
        buf[0..32].copy_from_slice(entry.shard_id.as_bytes());
        buf[32..40].copy_from_slice(&entry.expanded_files.to_le_bytes());
        buf[40..48].copy_from_slice(&entry.expanded_bytes.to_le_bytes());
        buf[48..56].copy_from_slice(&entry.max_tree_bytes.to_le_bytes());
        buf[56..64].copy_from_slice(&entry.max_dir_entries.to_le_bytes());
        buf[64..72].copy_from_slice(&entry.max_blob_bytes.to_le_bytes());
        buf[72..80].copy_from_slice(&entry.max_subtree_depth.to_le_bytes());
        let _ = write_atomic(self.cas.root(), &self.tree_path(key), &buf);
    }

    pub fn get_blob(&self, key: Hash256) -> Option<BlobCacheEntry> {
        let bytes = fs::read(self.blob_path(key)).ok()?;
        if bytes.len() != 41 {
            return None;
        }
        let kind = match bytes[0] {
            1 => ObjectKind::Blob,
            2 => ObjectKind::ExtentShard,
            _ => return None,
        };
        Some(BlobCacheEntry {
            kind,
            target_id: Hash256(bytes[1..33].try_into().unwrap()),
            size: u64::from_le_bytes(bytes[33..41].try_into().unwrap()),
        })
    }

    pub fn put_blob(&self, key: Hash256, entry: BlobCacheEntry) {
        let tag = match entry.kind {
            ObjectKind::Blob => 1u8,
            ObjectKind::ExtentShard => 2u8,
            ObjectKind::DirShard => return,
        };
        let mut buf = [0u8; 41];
        buf[0] = tag;
        buf[1..33].copy_from_slice(entry.target_id.as_bytes());
        buf[33..41].copy_from_slice(&entry.size.to_le_bytes());
        let _ = write_atomic(self.cas.root(), &self.blob_path(key), &buf);
    }
}

fn write_atomic(cas_root: &Path, dst: &Path, bytes: &[u8]) -> std::io::Result<()> {
    if let Some(parent) = dst.parent() {
        fs::create_dir_all(parent)?;
    }
    let tmp_dir = cas_root.join("tmp");
    fs::create_dir_all(&tmp_dir)?;
    let seq = TMP_SEQ.fetch_add(1, Ordering::Relaxed);
    let tmp = tmp_dir.join(format!("gitmap-{}-{seq}.tmp", std::process::id()));
    {
        let mut f = OpenOptions::new()
            .write(true)
            .create_new(true)
            .open(&tmp)?;
        f.write_all(bytes)?;
    }
    fs::rename(&tmp, dst)
}
