//! Zero-checkout, SHA-1-verified direct Git object-store -> `merklefs` `DirShard` converter.

use std::collections::{HashMap, HashSet};
use std::fs;
use std::os::unix::fs::MetadataExt;
use std::path::{Path, PathBuf};
use std::rc::Rc;
use std::time::Instant;

use gix_hash::ObjectId;
use gix_object::{CommitRef, Find, FindHeader, Kind, TagRef, TreeRef};
use merklefs_cas::{CasStore, GcPinGuard, ObjectKind};
use merklefs_format::{
    build_prolly_dir, hash_blob, validate_entry_name, DirEntryInput, ExtentShardBuilder, Hash256,
    CHUNK_THRESHOLD_BYTES, DEFAULT_CHUNK_SIZE, INLINE_MAX_BYTES, MAX_NAMESPACE_DEPTH,
};
use merklefs_index::{build_trigram_index, IndexBuildStats, DEFAULT_MAX_INDEXED_FILE_BYTES};
use serde::{Deserialize, Serialize};
use sha1_checked::Digest as _;

use crate::cache::{BlobCacheEntry, GitMapCache, RepoScope, TreeCacheEntry};
use crate::error::GitIngestError;

pub const CONVERTER_VERSION: u32 = 1;
pub const DEFAULT_MAX_BLOB_BYTES: u64 = 256 * 1024 * 1024;
pub const DEFAULT_MAX_TREE_BYTES: u64 = 64 * 1024 * 1024;
pub const DEFAULT_MAX_DIR_ENTRIES: usize = 500_000;
pub const DEFAULT_MAX_TOTAL_FILES: u64 = 2_000_000;
const MAX_PACKED_REFS_BYTES: u64 = 16 * 1024 * 1024;
const MAX_REF_HOPS: usize = 16;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "kebab-case")]
pub enum SubmoduleMode {
    /// Materialize a canonical empty directory (matching uninitialized checkout / git archive).
    EmptyDir,
    /// Omit gitlink entries (still validated for `.git` & duplicate names before skipping).
    Skip,
    /// Fail ingest if any `160000` gitlink entry is encountered.
    Error,
}

impl SubmoduleMode {
    fn tag(self) -> u8 {
        match self {
            SubmoduleMode::EmptyDir => 1,
            SubmoduleMode::Skip => 2,
            SubmoduleMode::Error => 3,
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "kebab-case")]
pub enum SymlinkPolicy {
    /// Preserve valid Git symlink target bytes (`1..=4096` bytes, no NUL).
    Preserve,
    /// Reject absolute targets (leading `/`) and any `..` path component.
    SafeRelative,
}

impl SymlinkPolicy {
    fn tag(self) -> u8 {
        match self {
            SymlinkPolicy::Preserve => 1,
            SymlinkPolicy::SafeRelative => 2,
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum MtimePolicy {
    /// Fixed canonical `mtime_ns` (default `0` -> maximum cross-commit tree deduplication).
    Fixed(i64),
    /// Use the resolved commit's committer timestamp (`secs * 1e9`, checked & clamped `>= 0`).
    CommitTime,
}

#[derive(Debug, Clone)]
pub struct GitIngestOptions {
    pub submodule_mode: SubmoduleMode,
    pub symlink_policy: SymlinkPolicy,
    pub mtime_policy: MtimePolicy,
    pub build_index: bool,
    pub max_indexed_file_bytes: u32,
    pub pin_name: Option<String>,
    pub max_blob_bytes: u64,
    pub max_tree_bytes: u64,
    pub max_dir_entries: usize,
    pub max_total_files: u64,
}

impl Default for GitIngestOptions {
    fn default() -> Self {
        Self {
            submodule_mode: SubmoduleMode::EmptyDir,
            symlink_policy: SymlinkPolicy::Preserve,
            mtime_policy: MtimePolicy::Fixed(0),
            build_index: false,
            max_indexed_file_bytes: DEFAULT_MAX_INDEXED_FILE_BYTES,
            pin_name: None,
            max_blob_bytes: DEFAULT_MAX_BLOB_BYTES,
            max_tree_bytes: DEFAULT_MAX_TREE_BYTES,
            max_dir_entries: DEFAULT_MAX_DIR_ENTRIES,
            max_total_files: DEFAULT_MAX_TOTAL_FILES,
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct GitIngestReport {
    pub rev: String,
    pub commit_oid: Option<String>,
    pub tree_oid: String,
    pub root_shard_id: String,
    pub mtime_ns: i64,
    pub expanded_files: u64,
    pub expanded_bytes: u64,
    pub dirs_built: u64,
    pub dirs_reused: u64,
    pub files_inline: u64,
    pub files_blob: u64,
    pub files_chunked: u64,
    pub blobs_reused: u64,
    pub symlinks: u64,
    pub submodules: u64,
    pub elapsed_ms: u64,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub index: Option<IndexBuildStats>,
}

/// Directly ingest a Git commit/ref/tree from `repo_path` (bare or normal repo) into `cas`
/// with **zero working-tree checkout**, strict git-dir confinement, and collision-checked SHA-1
/// verification on every decoded object.
pub fn ingest_git_rev(
    cas: &CasStore,
    repo_path: &Path,
    rev: &str,
    opts: &GitIngestOptions,
) -> Result<GitIngestReport, GitIngestError> {
    let t0 = Instant::now();
    let (git_dir, scope) = resolve_and_validate_git_dir(repo_path)?;
    validate_git_config(&git_dir)?;

    let objects_dir = git_dir.join("objects");
    let alloc_cap = opts
        .max_blob_bytes
        .max(opts.max_tree_bytes)
        .min(usize::MAX as u64) as usize;
    let mut no_replacements = std::iter::empty::<(ObjectId, ObjectId)>();
    let odb = gix_odb::Store::at_opts(
        objects_dir,
        gix_hash::Kind::Sha1,
        &mut no_replacements,
        gix_odb::store::init::Options {
            slots: Default::default(),
            use_multi_pack_index: true,
            current_dir: None,
            alloc_limit_bytes: Some(alloc_cap),
            ..Default::default()
        },
    )
    .map_err(|e| GitIngestError::Odb(e.to_string()))?;
    let odb = Rc::new(odb);
    let handle: gix_odb::Handle = odb.to_handle().into();
    let handle = handle.with_pack_cache(|| {
        Box::new(gix_odb::pack::cache::lru::MemoryCappedHashmap::new(64 * 1024 * 1024))
    });

    let (commit_oid, root_tree_oid, commit_time_secs) =
        resolve_rev_to_tree(&git_dir, &handle, rev, opts.max_tree_bytes)?;

    let mtime_ns: i64 = match opts.mtime_policy {
        MtimePolicy::Fixed(ns) => ns.max(0),
        MtimePolicy::CommitTime => {
            let secs = commit_time_secs.unwrap_or(0).max(0);
            secs.checked_mul(1_000_000_000).unwrap_or(i64::MAX)
        }
    };

    let mut ctx = ConvertCtx {
        cas,
        handle: &handle,
        cache: GitMapCache::new(cas, scope),
        opts,
        mtime_ns,
        visiting: HashSet::new(),
        mem_trees: HashMap::new(),
        mem_blobs: HashMap::new(),
        empty_dir_shard: None,
        leases: Vec::new(),
        total_expanded_files: 0,
        dirs_built: 0,
        dirs_reused: 0,
        files_inline: 0,
        files_blob: 0,
        files_chunked: 0,
        blobs_reused: 0,
        symlinks: 0,
        submodules: 0,
    };

    let root_entry = ctx.convert_tree(root_tree_oid, 0)?;

    // Verify full transitive closure exists in CAS before pinning/returning!
    if !cas.is_object_complete(ObjectKind::DirShard, root_entry.shard_id) {
        return Err(GitIngestError::Odb(
            "converted root_shard_id failed closure completeness check".into(),
        ));
    }

    if let Some(ref pin) = opts.pin_name {
        cas.pin_root(pin, root_entry.shard_id)?;
    }

    let index_stats = if opts.build_index {
        let (_idx, stats) =
            build_trigram_index(cas, root_entry.shard_id, opts.max_indexed_file_bytes)?;
        Some(stats)
    } else {
        None
    };

    // Release GC pin leases only after optional pin & index build complete.
    drop(ctx.leases);

    Ok(GitIngestReport {
        rev: rev.to_string(),
        commit_oid: commit_oid.map(|o| o.to_hex().to_string()),
        tree_oid: root_tree_oid.to_hex().to_string(),
        root_shard_id: root_entry.shard_id.to_hex(),
        mtime_ns,
        expanded_files: root_entry.expanded_files,
        expanded_bytes: root_entry.expanded_bytes,
        dirs_built: ctx.dirs_built,
        dirs_reused: ctx.dirs_reused,
        files_inline: ctx.files_inline,
        files_blob: ctx.files_blob,
        files_chunked: ctx.files_chunked,
        blobs_reused: ctx.blobs_reused,
        symlinks: ctx.symlinks,
        submodules: ctx.submodules,
        elapsed_ms: t0.elapsed().as_millis() as u64,
        index: index_stats,
    })
}

struct ConvertCtx<'a> {
    cas: &'a CasStore,
    handle: &'a gix_odb::Handle,
    cache: GitMapCache<'a>,
    opts: &'a GitIngestOptions,
    mtime_ns: i64,
    visiting: HashSet<ObjectId>,
    mem_trees: HashMap<ObjectId, TreeCacheEntry>,
    mem_blobs: HashMap<ObjectId, BlobCacheEntry>,
    empty_dir_shard: Option<Hash256>,
    leases: Vec<GcPinGuard>,
    total_expanded_files: u64,
    dirs_built: u64,
    dirs_reused: u64,
    files_inline: u64,
    files_blob: u64,
    files_chunked: u64,
    blobs_reused: u64,
    symlinks: u64,
    submodules: u64,
}

impl<'a> ConvertCtx<'a> {
    fn add_expanded_files(&mut self, delta: u64) -> Result<(), GitIngestError> {
        self.total_expanded_files = self
            .total_expanded_files
            .checked_add(delta)
            .ok_or(GitIngestError::LimitExceeded("expanded_files overflow"))?;
        if self.total_expanded_files > self.opts.max_total_files {
            return Err(GitIngestError::LimitExceeded(
                "expanded file count exceeds max_total_files",
            ));
        }
        Ok(())
    }

    fn get_or_build_empty_dir(&mut self) -> Result<Hash256, GitIngestError> {
        if let Some(id) = self.empty_dir_shard {
            return Ok(id);
        }
        let id = build_prolly_dir(&[], self.cas)?;
        self.leases.push(self.cas.pin_object_lease(ObjectKind::DirShard, id));
        self.empty_dir_shard = Some(id);
        Ok(id)
    }

    fn convert_tree(
        &mut self,
        tree_oid: ObjectId,
        depth: usize,
    ) -> Result<TreeCacheEntry, GitIngestError> {
        if depth > MAX_NAMESPACE_DEPTH {
            return Err(GitIngestError::DepthExceeded(MAX_NAMESPACE_DEPTH));
        }
        if !self.visiting.insert(tree_oid) {
            return Err(GitIngestError::TreeCycle(tree_oid.to_hex().to_string()));
        }

        // 1. In-memory memoization hit (same ingest run — already verified & leased!).
        if let Some(&entry) = self.mem_trees.get(&tree_oid) {
            self.visiting.remove(&tree_oid);
            self.add_expanded_files(entry.expanded_files)?;
            self.dirs_reused += 1;
            return Ok(entry);
        }

        // 2. Persistent repo-scoped + policy-fingerprinted `git-map/v1` cache hit.
        let cache_key = self.cache.tree_key(
            tree_oid.as_bytes(),
            self.mtime_ns,
            self.opts.submodule_mode.tag(),
            self.opts.symlink_policy.tag(),
            CONVERTER_VERSION,
        );
        if let Some(cached) = self.cache.get_tree(cache_key) {
            let lease = self
                .cas
                .pin_object_lease(ObjectKind::DirShard, cached.shard_id);
            if self
                .cas
                .is_object_complete(ObjectKind::DirShard, cached.shard_id)
            {
                self.visiting.remove(&tree_oid);
                self.add_expanded_files(cached.expanded_files)?;
                self.leases.push(lease);
                self.mem_trees.insert(tree_oid, cached);
                self.dirs_reused += 1;
                return Ok(cached);
            }
        }

        // 3. Cache miss: read & SHA-1-verify Git tree object!
        let res = self.convert_tree_uncached(tree_oid, depth, cache_key);
        self.visiting.remove(&tree_oid);
        res
    }

    fn convert_tree_uncached(
        &mut self,
        tree_oid: ObjectId,
        depth: usize,
        cache_key: Hash256,
    ) -> Result<TreeCacheEntry, GitIngestError> {
        let raw = read_verified_object(self.handle, tree_oid, Kind::Tree, self.opts.max_tree_bytes)?;
        let tree_ref = TreeRef::from_bytes(&raw, gix_hash::Kind::Sha1)
            .map_err(|e| GitIngestError::Odb(format!("malformed git tree: {e}")))?;

        if tree_ref.entries.len() > self.opts.max_dir_entries {
            return Err(GitIngestError::LimitExceeded(
                "directory entry count exceeds max_dir_entries",
            ));
        }

        // Validate ALL raw names (including `.git` / NTFS / HFS & duplicates) BEFORE any Skip filtering!
        let mut seen_names: HashSet<&[u8]> = HashSet::with_capacity(tree_ref.entries.len());
        let mut entries: Vec<DirEntryInput> = Vec::with_capacity(tree_ref.entries.len());
        let mut expanded_files = 0u64;
        let mut expanded_bytes = 0u64;

        for ent in tree_ref.entries {
            let name: &[u8] = ent.filename.as_ref();
            validate_entry_name(name).map_err(|_| GitIngestError::ForbiddenName("invalid entry name"))?;
            if is_forbidden_dot_git(name) {
                return Err(GitIngestError::ForbiddenName("'.git' entry is unconditionally forbidden"));
            }
            if !seen_names.insert(name) {
                return Err(GitIngestError::DuplicateEntry);
            }

            let raw_mode = ent.mode.value() as u32;
            let child_oid = ent.oid.to_owned();

            match raw_mode {
                0o040000 => {
                    let sub = self.convert_tree(child_oid, depth + 1)?;
                    expanded_files = expanded_files
                        .checked_add(sub.expanded_files)
                        .ok_or(GitIngestError::LimitExceeded("expanded_files overflow"))?;
                    expanded_bytes = expanded_bytes.saturating_add(sub.expanded_bytes);
                    entries.push(DirEntryInput::dir(
                        name.to_vec(),
                        0o755,
                        self.mtime_ns,
                        sub.shard_id,
                    ));
                }
                0o100644 | 0o100664 | 0o100755 | 0o100775 => {
                    let posix_mode = if (raw_mode & 0o100) != 0 { 0o755 } else { 0o644 };
                    self.add_expanded_files(1)?;
                    expanded_files += 1;

                    let (entry, sz) = self.convert_regular_file(name, child_oid, posix_mode)?;
                    expanded_bytes = expanded_bytes.saturating_add(sz);
                    entries.push(entry);
                }
                0o120000 => {
                    if name.eq_ignore_ascii_case(b".gitmodules") {
                        return Err(GitIngestError::ForbiddenName(
                            "symlink named .gitmodules is forbidden",
                        ));
                    }
                    let target = read_verified_object(
                        self.handle,
                        child_oid,
                        Kind::Blob,
                        INLINE_MAX_BYTES as u64,
                    )?;
                    validate_symlink_target(&target, self.opts.symlink_policy)?;
                    self.symlinks += 1;
                    entries.push(DirEntryInput::symlink(
                        name.to_vec(),
                        self.mtime_ns,
                        target,
                    ));
                }
                0o160000 => {
                    self.submodules += 1;
                    match self.opts.submodule_mode {
                        SubmoduleMode::EmptyDir => {
                            let empty_id = self.get_or_build_empty_dir()?;
                            entries.push(DirEntryInput::dir(
                                name.to_vec(),
                                0o755,
                                self.mtime_ns,
                                empty_id,
                            ));
                        }
                        SubmoduleMode::Skip => {}
                        SubmoduleMode::Error => return Err(GitIngestError::SubmoduleRejected),
                    }
                }
                other => return Err(GitIngestError::UnsupportedMode(other)),
            }
        }

        // CRITICAL: Git sorts directories as if suffixed with '/' (`foo-bar` < `foo/`),
        // whereas merklefs DirShard requires strict raw byte lexicographical sort (`foo` < `foo-bar`).
        entries.sort_unstable_by(|a, b| a.name.cmp(&b.name));

        let shard_id = build_prolly_dir(&entries, self.cas)?;
        let lease = self.cas.pin_object_lease(ObjectKind::DirShard, shard_id);
        self.leases.push(lease);

        let result = TreeCacheEntry {
            shard_id,
            expanded_files,
            expanded_bytes,
        };
        self.cache.put_tree(cache_key, result);
        self.mem_trees.insert(tree_oid, result);
        self.dirs_built += 1;
        Ok(result)
    }

    fn convert_regular_file(
        &mut self,
        name: &[u8],
        blob_oid: ObjectId,
        posix_mode: u32,
    ) -> Result<(DirEntryInput, u64), GitIngestError> {
        // Check header size FIRST before touching payload!
        let hdr = self
            .handle
            .try_header(&blob_oid)
            .map_err(|e| GitIngestError::Odb(e.to_string()))?
            .ok_or_else(|| GitIngestError::MissingObject(blob_oid.to_hex().to_string()))?;
        if hdr.kind != Kind::Blob {
            return Err(GitIngestError::ObjectKindMismatch {
                oid: blob_oid.to_hex().to_string(),
                expected: "blob",
                actual: kind_name(hdr.kind),
            });
        }
        if hdr.size > self.opts.max_blob_bytes {
            return Err(GitIngestError::LimitExceeded(
                "git blob exceeds max_blob_bytes",
            ));
        }

        // Inline files (<= 4 KiB) are embedded directly into DirShard.
        if hdr.size <= INLINE_MAX_BYTES as u64 {
            let data = read_verified_object_known_header(self.handle, blob_oid, Kind::Blob, hdr.size)?;
            let sz = data.len() as u64;
            self.files_inline += 1;
            return Ok((
                DirEntryInput::file_inline(name.to_vec(), posix_mode, self.mtime_ns, data),
                sz,
            ));
        }

        // Non-inline (> 4 KiB): check in-memory & persistent repo-scoped blob map cache.
        if let Some(&cached) = self.mem_blobs.get(&blob_oid) {
            self.blobs_reused += 1;
            return Ok((
                make_non_inline_entry(name, cached, posix_mode, self.mtime_ns),
                cached.size,
            ));
        }

        let bkey = self.cache.blob_key(blob_oid.as_bytes(), CONVERTER_VERSION);
        if let Some(cached) = self.cache.get_blob(bkey) {
            let lease = self.cas.pin_object_lease(cached.kind, cached.target_id);
            if self.cas.is_object_complete(cached.kind, cached.target_id) {
                self.leases.push(lease);
                self.mem_blobs.insert(blob_oid, cached);
                self.blobs_reused += 1;
                return Ok((
                    make_non_inline_entry(name, cached, posix_mode, self.mtime_ns),
                    cached.size,
                ));
            }
        }

        // Cache miss: decode & SHA-1-verify blob payload, then publish to CAS!
        let data = read_verified_object_known_header(self.handle, blob_oid, Kind::Blob, hdr.size)?;
        let sz = data.len() as u64;

        let cached = if sz <= CHUNK_THRESHOLD_BYTES {
            let blob_id = self.cas.put_blob_bytes_local(&data)?;
            let lease = self.cas.pin_object_lease(ObjectKind::Blob, blob_id);
            self.leases.push(lease);
            self.files_blob += 1;
            BlobCacheEntry {
                kind: ObjectKind::Blob,
                target_id: blob_id,
                size: sz,
            }
        } else {
            let chunk_size = DEFAULT_CHUNK_SIZE as usize;
            let mut chunk_ids = Vec::with_capacity(data.len().div_ceil(chunk_size));
            for chunk in data.chunks(chunk_size) {
                if chunk.iter().all(|&b| b == 0) {
                    chunk_ids.push(Hash256::ZERO);
                } else {
                    let cid = self.cas.put_blob_bytes_local(chunk)?;
                    self.leases.push(self.cas.pin_object_lease(ObjectKind::Blob, cid));
                    chunk_ids.push(cid);
                }
            }
            let (_ext_id, ext_bytes) = ExtentShardBuilder::encode(sz, DEFAULT_CHUNK_SIZE, &chunk_ids)?;
            let ext = self.cas.put_extent_shard_local(ext_bytes)?;
            let ext_id = ext.id();
            self.leases
                .push(self.cas.pin_object_lease(ObjectKind::ExtentShard, ext_id));
            self.files_chunked += 1;
            BlobCacheEntry {
                kind: ObjectKind::ExtentShard,
                target_id: ext_id,
                size: sz,
            }
        };

        self.cache.put_blob(bkey, cached);
        self.mem_blobs.insert(blob_oid, cached);
        Ok((
            make_non_inline_entry(name, cached, posix_mode, self.mtime_ns),
            sz,
        ))
    }
}

fn make_non_inline_entry(
    name: &[u8],
    cached: BlobCacheEntry,
    posix_mode: u32,
    mtime_ns: i64,
) -> DirEntryInput {
    match cached.kind {
        ObjectKind::ExtentShard => {
            DirEntryInput::file_chunked(name.to_vec(), posix_mode, cached.size, mtime_ns, cached.target_id)
        }
        _ => DirEntryInput::file_blob(name.to_vec(), posix_mode, cached.size, mtime_ns, cached.target_id),
    }
}

fn kind_name(k: Kind) -> &'static str {
    match k {
        Kind::Tree => "tree",
        Kind::Blob => "blob",
        Kind::Commit => "commit",
        Kind::Tag => "tag",
    }
}

/// Strictly read & verify a Git object with pre-decode header check AND collision-detecting SHA-1!
fn read_verified_object(
    handle: &gix_odb::Handle,
    oid: ObjectId,
    expected_kind: Kind,
    max_bytes: u64,
) -> Result<Vec<u8>, GitIngestError> {
    let hdr = handle
        .try_header(&oid)
        .map_err(|e| GitIngestError::Odb(e.to_string()))?
        .ok_or_else(|| GitIngestError::MissingObject(oid.to_hex().to_string()))?;
    if hdr.kind != expected_kind {
        return Err(GitIngestError::ObjectKindMismatch {
            oid: oid.to_hex().to_string(),
            expected: kind_name(expected_kind),
            actual: kind_name(hdr.kind),
        });
    }
    if hdr.size > max_bytes {
        return Err(GitIngestError::LimitExceeded(
            "git object size exceeds safety cap",
        ));
    }
    read_verified_object_known_header(handle, oid, expected_kind, hdr.size)
}

fn read_verified_object_known_header(
    handle: &gix_odb::Handle,
    oid: ObjectId,
    expected_kind: Kind,
    expected_size: u64,
) -> Result<Vec<u8>, GitIngestError> {
    let mut buf = Vec::with_capacity(expected_size as usize);
    let obj = handle
        .try_find(&oid, &mut buf)
        .map_err(|e| GitIngestError::Odb(e.to_string()))?
        .ok_or_else(|| GitIngestError::MissingObject(oid.to_hex().to_string()))?;
    if obj.kind != expected_kind {
        return Err(GitIngestError::ObjectKindMismatch {
            oid: oid.to_hex().to_string(),
            expected: kind_name(expected_kind),
            actual: kind_name(obj.kind),
        });
    }
    if obj.data.len() as u64 != expected_size {
        return Err(GitIngestError::ObjectIntegrityFailure(oid.to_hex().to_string()));
    }

    // Recompute collision-detecting SHA-1 over canonical Git object header + payload!
    let mut hasher = sha1_checked::Sha1::new();
    let header_str = format!("{} {}\0", kind_name(obj.kind), obj.data.len());
    hasher.update(header_str.as_bytes());
    hasher.update(obj.data);
    let digest = hasher.try_finalize();
    if digest.has_collision() || digest.hash().as_slice() != oid.as_bytes() {
        return Err(GitIngestError::ObjectIntegrityFailure(oid.to_hex().to_string()));
    }

    Ok(obj.data.to_vec())
}

/// Strictly resolve `repo_path` to a real git dir (rejecting symlinks, `gitdir:` files,
/// `commondir`, and non-empty `objects/info/alternates`) and return `(git_dir, RepoScope)`.
fn resolve_and_validate_git_dir(repo_path: &Path) -> Result<(PathBuf, RepoScope), GitIngestError> {
    let root_meta = fs::symlink_metadata(repo_path)
        .map_err(|_| GitIngestError::UnsafeGitDir("repo_path does not exist"))?;
    if root_meta.file_type().is_symlink() || !root_meta.is_dir() {
        return Err(GitIngestError::UnsafeGitDir(
            "repo_path must be a real directory (not a symlink)",
        ));
    }

    let dot_git = repo_path.join(".git");
    let git_dir = if let Ok(dg_meta) = fs::symlink_metadata(&dot_git) {
        if dg_meta.file_type().is_symlink() || !dg_meta.is_dir() {
            return Err(GitIngestError::UnsafeGitDir(
                ".git file indirection (gitdir:) or symlink is rejected",
            ));
        }
        dot_git
    } else if repo_path.join("HEAD").exists() && repo_path.join("objects").exists() {
        repo_path.to_path_buf()
    } else {
        return Err(GitIngestError::UnsafeGitDir(
            "path is neither a bare git repo nor a repository containing a .git directory",
        ));
    };

    let gd_meta = fs::symlink_metadata(&git_dir)?;
    if gd_meta.file_type().is_symlink() || !gd_meta.is_dir() {
        return Err(GitIngestError::UnsafeGitDir("git_dir must be a real directory"));
    }

    // Reject commondir (worktree escape) and non-empty alternates (host ODB escape).
    if fs::symlink_metadata(git_dir.join("commondir")).is_ok() {
        return Err(GitIngestError::UnsafeGitDir("commondir indirection is rejected"));
    }
    let alt_path = git_dir.join("objects").join("info").join("alternates");
    if let Ok(alt_meta) = fs::symlink_metadata(&alt_path) {
        if alt_meta.file_type().is_symlink() {
            return Err(GitIngestError::UnsafeGitDir("alternates symlink is rejected"));
        }
        let content = fs::read_to_string(&alt_path).unwrap_or_default();
        if content
            .lines()
            .any(|l| !l.trim().is_empty() && !l.trim_start().starts_with('#'))
        {
            return Err(GitIngestError::UnsafeGitDir(
                "non-empty objects/info/alternates is rejected",
            ));
        }
    }

    // Ensure NO symlinks exist inside key git_dir subtrees (HEAD, config, packed-refs, objects, refs).
    for top in ["HEAD", "config", "packed-refs"] {
        let p = git_dir.join(top);
        if let Ok(m) = fs::symlink_metadata(&p) {
            if m.file_type().is_symlink() {
                return Err(GitIngestError::UnsafeGitDir(
                    "symlink in git metadata is rejected",
                ));
            }
        }
    }
    for sub in ["objects", "refs"] {
        let p = git_dir.join(sub);
        if fs::symlink_metadata(&p).is_ok() {
            reject_symlinks_recursive(&p, 0)?;
        }
    }

    Ok((
        git_dir,
        RepoScope {
            dev: gd_meta.dev(),
            ino: gd_meta.ino(),
        },
    ))
}

fn reject_symlinks_recursive(dir: &Path, depth: usize) -> Result<(), GitIngestError> {
    if depth > 32 {
        return Err(GitIngestError::UnsafeGitDir("excessive git_dir nesting"));
    }
    let meta = fs::symlink_metadata(dir)?;
    if meta.file_type().is_symlink() {
        return Err(GitIngestError::UnsafeGitDir(
            "symlink inside git_dir is rejected",
        ));
    }
    if !meta.is_dir() {
        return Ok(());
    }
    for ent in fs::read_dir(dir)? {
        let ent = ent?;
        let p = ent.path();
        let m = fs::symlink_metadata(&p)?;
        if m.file_type().is_symlink() {
            return Err(GitIngestError::UnsafeGitDir(
                "symlink inside git_dir is rejected",
            ));
        }
        if m.is_dir() {
            reject_symlinks_recursive(&p, depth + 1)?;
        }
    }
    Ok(())
}

/// Parse `git_dir/config` strictly without evaluating includes or external commands.
/// Fails closed on `repositoryformatversion > 1`, `[include]`/`[includeIf]`, SHA-256,
/// promisor/partial-clone, reftable, or unknown `extensions.*`.
fn validate_git_config(git_dir: &Path) -> Result<(), GitIngestError> {
    let cfg_path = git_dir.join("config");
    let Ok(meta) = fs::symlink_metadata(&cfg_path) else {
        return Ok(());
    };
    if meta.file_type().is_symlink() || meta.len() > 2 * 1024 * 1024 {
        return Err(GitIngestError::UnsupportedRepoConfig(
            "invalid or oversized git config",
        ));
    }
    let raw = fs::read_to_string(&cfg_path)?;
    let mut section = String::new();
    for line in raw.lines() {
        let trimmed = line.trim();
        if trimmed.is_empty() || trimmed.starts_with('#') || trimmed.starts_with(';') {
            continue;
        }
        if trimmed.starts_with('[') {
            let end = trimmed.find(']').unwrap_or(trimmed.len());
            let header = trimmed[1..end].trim();
            let sec_name = header
                .split_whitespace()
                .next()
                .unwrap_or("")
                .to_ascii_lowercase();
            if sec_name == "include" || sec_name == "includeif" {
                return Err(GitIngestError::UnsupportedRepoConfig(
                    "config [include]/[includeIf] is rejected",
                ));
            }
            section = sec_name;
            continue;
        }
        let Some((k, v)) = trimmed.split_once('=') else {
            continue;
        };
        let key = k.trim().to_ascii_lowercase();
        let val = v
            .split('#')
            .next()
            .unwrap_or("")
            .split(';')
            .next()
            .unwrap_or("")
            .trim()
            .trim_matches('"')
            .to_ascii_lowercase();

        if section == "core" && key == "repositoryformatversion" {
            let ver: u32 = val.parse().map_err(|_| {
                GitIngestError::UnsupportedRepoConfig("invalid repositoryformatversion")
            })?;
            if ver > 1 {
                return Err(GitIngestError::UnsupportedRepoConfig(
                    "repositoryformatversion > 1 is unsupported",
                ));
            }
        } else if section == "extensions" {
            match key.as_str() {
                "objectformat" if val == "sha1" => {}
                "objectformat" => {
                    return Err(GitIngestError::UnsupportedRepoConfig(
                        "only extensions.objectFormat=sha1 is supported",
                    ));
                }
                "refstorage" if val == "files" => {}
                "noop" => {}
                _ => {
                    return Err(GitIngestError::UnsupportedRepoConfig(
                        "unsupported git repository extension",
                    ));
                }
            }
        } else if key == "promisor" && (val == "true" || val == "1" || val == "yes") {
            return Err(GitIngestError::UnsupportedRepoConfig(
                "promisor/partial-clone repositories are unsupported",
            ));
        }
    }
    Ok(())
}

/// Strictly resolve a revision expression (`HEAD`, branch/tag/full ref, 40-hex OID, `~N`, `^`,
/// `^{tree}`, `^{commit}`) into `(Option<commit_oid>, tree_oid, Option<commit_time_secs>)`.
fn resolve_rev_to_tree(
    git_dir: &Path,
    handle: &gix_odb::Handle,
    rev: &str,
    max_obj_bytes: u64,
) -> Result<(Option<ObjectId>, ObjectId, Option<i64>), GitIngestError> {
    if rev.is_empty() || rev.contains('\0') || rev.starts_with(":/") || rev.contains("@{") {
        return Err(GitIngestError::RevNotFound(rev.to_string()));
    }

    // Peel optional suffix: `^{tree}`, `^{commit}`, `~N`, `^`
    let (base_part, peel_tree, ancestor_steps) = parse_rev_suffix(rev)?;

    let start_oid = if base_part.len() == 40 && base_part.bytes().all(|b| b.is_ascii_hexdigit()) {
        ObjectId::from_hex(base_part.as_bytes())
            .map_err(|_| GitIngestError::RevNotFound(rev.to_string()))?
    } else {
        resolve_ref_name(git_dir, base_part)?
    };

    // Peel tags & walk first-parent ancestors if `~N`/`^` was requested.
    let mut cur = peel_tags(handle, start_oid, max_obj_bytes)?;
    for _ in 0..ancestor_steps {
        let raw = read_verified_object(handle, cur, Kind::Commit, max_obj_bytes)?;
        let commit = CommitRef::from_bytes(&raw, gix_hash::Kind::Sha1)
            .map_err(|e| GitIngestError::Odb(format!("malformed commit: {e}")))?;
        let Some(parent_hex) = commit.parents.first() else {
            return Err(GitIngestError::RevNotFound(format!(
                "{rev} has no parent commit"
            )));
        };
        cur = ObjectId::from_hex(parent_hex.as_ref())
            .map_err(|_| GitIngestError::Odb("invalid parent OID".into()))?;
    }

    let hdr = handle
        .try_header(&cur)
        .map_err(|e| GitIngestError::Odb(e.to_string()))?
        .ok_or_else(|| GitIngestError::MissingObject(cur.to_hex().to_string()))?;

    match hdr.kind {
        Kind::Commit => {
            let raw = read_verified_object(handle, cur, Kind::Commit, max_obj_bytes)?;
            let commit = CommitRef::from_bytes(&raw, gix_hash::Kind::Sha1)
                .map_err(|e| GitIngestError::Odb(format!("malformed commit: {e}")))?;
            let tree_oid = commit.tree();
            let commit_secs = commit.committer().ok().and_then(|c| c.time().ok()).map(|t| t.seconds);
            Ok((Some(cur), tree_oid, commit_secs))
        }
        Kind::Tree => {
            if ancestor_steps > 0 && !peel_tree {
                return Err(GitIngestError::RevNotFound(rev.to_string()));
            }
            Ok((None, cur, None))
        }
        other => Err(GitIngestError::ObjectKindMismatch {
            oid: cur.to_hex().to_string(),
            expected: "commit or tree",
            actual: kind_name(other),
        }),
    }
}

fn parse_rev_suffix(rev: &str) -> Result<(&str, bool, usize), GitIngestError> {
    let mut s = rev;
    let mut peel_tree = false;
    if let Some(stripped) = s.strip_suffix("^{tree}") {
        s = stripped;
        peel_tree = true;
    } else if let Some(stripped) = s.strip_suffix("^{commit}") {
        s = stripped;
    }

    let mut steps = 0usize;
    loop {
        if let Some(stripped) = s.strip_suffix('^') {
            s = stripped;
            steps = steps.saturating_add(1);
        } else if let Some(pos) = s.rfind('~') {
            let num_str = &s[pos + 1..];
            let n: usize = if num_str.is_empty() {
                1
            } else {
                num_str
                    .parse()
                    .map_err(|_| GitIngestError::RevNotFound(rev.to_string()))?
            };
            s = &s[..pos];
            steps = steps.saturating_add(n);
        } else {
            break;
        }
        if steps > 10_000 {
            return Err(GitIngestError::LimitExceeded("revision ancestor depth too large"));
        }
    }
    Ok((s, peel_tree, steps))
}

fn peel_tags(
    handle: &gix_odb::Handle,
    mut oid: ObjectId,
    max_obj_bytes: u64,
) -> Result<ObjectId, GitIngestError> {
    for _ in 0..MAX_REF_HOPS {
        let hdr = handle
            .try_header(&oid)
            .map_err(|e| GitIngestError::Odb(e.to_string()))?
            .ok_or_else(|| GitIngestError::MissingObject(oid.to_hex().to_string()))?;
        if hdr.kind != Kind::Tag {
            return Ok(oid);
        }
        let raw = read_verified_object(handle, oid, Kind::Tag, max_obj_bytes)?;
        let tag = TagRef::from_bytes(&raw, gix_hash::Kind::Sha1)
            .map_err(|e| GitIngestError::Odb(format!("malformed tag: {e}")))?;
        oid = tag.target();
    }
    Err(GitIngestError::LimitExceeded("tag peel depth exceeded"))
}

fn resolve_ref_name(git_dir: &Path, name: &str) -> Result<ObjectId, GitIngestError> {
    validate_safe_ref_name(name)?;
    let candidates: Vec<String> = if name == "HEAD" || name.starts_with("refs/") {
        vec![name.to_string()]
    } else {
        vec![
            format!("refs/heads/{name}"),
            format!("refs/tags/{name}"),
            format!("refs/remotes/{name}"),
            format!("refs/{name}"),
        ]
    };

    for cand in candidates {
        if let Some(oid) = read_ref_following_symrefs(git_dir, &cand, 0)? {
            return Ok(oid);
        }
    }
    Err(GitIngestError::RevNotFound(name.to_string()))
}

fn validate_safe_ref_name(name: &str) -> Result<(), GitIngestError> {
    if name.is_empty()
        || name.starts_with('/')
        || name.ends_with('/')
        || name.contains("..")
        || name.contains('\\')
        || name.contains('\0')
    {
        return Err(GitIngestError::RevNotFound(name.to_string()));
    }
    Ok(())
}

fn read_ref_following_symrefs(
    git_dir: &Path,
    ref_name: &str,
    depth: usize,
) -> Result<Option<ObjectId>, GitIngestError> {
    if depth > MAX_REF_HOPS {
        return Err(GitIngestError::LimitExceeded("symbolic ref loop"));
    }
    validate_safe_ref_name(ref_name)?;

    // 1. Loose ref file
    let loose = git_dir.join(ref_name);
    if let Ok(meta) = fs::symlink_metadata(&loose) {
        if meta.file_type().is_symlink() || !meta.is_file() || meta.len() > 4096 {
            return Err(GitIngestError::UnsafeGitDir("invalid loose ref"));
        }
        let text = fs::read_to_string(&loose)?;
        let trimmed = text.trim();
        if let Some(target) = trimmed.strip_prefix("ref:") {
            return read_ref_following_symrefs(git_dir, target.trim(), depth + 1);
        }
        let oid = ObjectId::from_hex(trimmed.as_bytes())
            .map_err(|_| GitIngestError::RevNotFound(ref_name.to_string()))?;
        return Ok(Some(oid));
    }

    // 2. packed-refs file
    let packed = git_dir.join("packed-refs");
    if let Ok(meta) = fs::symlink_metadata(&packed) {
        if meta.file_type().is_symlink() || meta.len() > MAX_PACKED_REFS_BYTES {
            return Err(GitIngestError::UnsafeGitDir("invalid or oversized packed-refs"));
        }
        let content = fs::read_to_string(&packed)?;
        for line in content.lines() {
            let l = line.trim();
            if l.is_empty() || l.starts_with('#') || l.starts_with('^') {
                continue;
            }
            if let Some((hex, rname)) = l.split_once(' ') {
                if rname == ref_name {
                    let oid = ObjectId::from_hex(hex.as_bytes())
                        .map_err(|_| GitIngestError::RevNotFound(ref_name.to_string()))?;
                    return Ok(Some(oid));
                }
            }
        }
    }

    Ok(None)
}

/// Unconditionally reject `.git` and Git's NTFS / HFS aliases (`.GIT`, `.git.`, `.git `,
/// `git~1`, `.git::$INDEX_ALLOCATION`, and HFS ignorable Unicode variants).
pub fn is_forbidden_dot_git(name: &[u8]) -> bool {
    if name.eq_ignore_ascii_case(b".git") {
        return true;
    }
    // Strip NTFS alternate data stream suffix (`:...`) and trailing dots/spaces.
    let before_colon = name.split(|&b| b == b':').next().unwrap_or(name);
    let trimmed = trim_trailing_dots_spaces(before_colon);
    if trimmed.eq_ignore_ascii_case(b".git") {
        return true;
    }
    // NTFS 8.3 short name (`git~1`, `gi~1`, etc. matching Git's `is_ntfs_dotgit` rule).
    if let Some(tilde) = trimmed.iter().position(|&b| b == b'~') {
        let prefix = &trimmed[..tilde];
        let suffix = &trimmed[tilde + 1..];
        if !suffix.is_empty()
            && suffix.iter().all(|b| b.is_ascii_digit())
            && (prefix.eq_ignore_ascii_case(b"git")
                || prefix.eq_ignore_ascii_case(b"gi")
                || prefix.eq_ignore_ascii_case(b"g"))
        {
            return true;
        }
    }
    // HFS+ ignorable Unicode stripping (U+200C..=U+200F, U+202A..=U+202E, U+206A..=U+206F, U+FEFF).
    if let Ok(s) = std::str::from_utf8(trimmed) {
        let stripped: String = s
            .chars()
            .filter(|&c| {
                !matches!(
                    c as u32,
                    0x200C..=0x200F | 0x202A..=0x202E | 0x206A..=0x206F | 0xFEFF
                )
            })
            .collect();
        if stripped.eq_ignore_ascii_case(".git") {
            return true;
        }
    }
    false
}

fn trim_trailing_dots_spaces(mut b: &[u8]) -> &[u8] {
    while let Some(&last) = b.last() {
        if last == b'.' || last == b' ' {
            b = &b[..b.len() - 1];
        } else {
            break;
        }
    }
    b
}

fn validate_symlink_target(target: &[u8], policy: SymlinkPolicy) -> Result<(), GitIngestError> {
    if target.is_empty() || target.len() > INLINE_MAX_BYTES {
        return Err(GitIngestError::InvalidSymlink(
            "symlink target must be 1..=4096 bytes",
        ));
    }
    if target.contains(&0) {
        return Err(GitIngestError::InvalidSymlink("symlink target contains NUL"));
    }
    if policy == SymlinkPolicy::SafeRelative {
        if target[0] == b'/' {
            return Err(GitIngestError::InvalidSymlink(
                "absolute symlink rejected under SafeRelative policy",
            ));
        }
        for comp in target.split(|&b| b == b'/') {
            if comp == b".." {
                return Err(GitIngestError::InvalidSymlink(
                    "'..' symlink component rejected under SafeRelative policy",
                ));
            }
        }
    }
    Ok(())
}

// Keep hash_blob referenced if needed in helper checks.
#[allow(dead_code)]
fn _use_hash_blob(b: &[u8]) -> Hash256 {
    hash_blob(b)
}
