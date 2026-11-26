//! Lock-free, Delta-Map-aware `SearchEngine` (`merklefs candidates` & `merklefs grep`),
//! verified `TrigramIndexCache`, metadata-only `diff_dir_trees` post-`SNAPSHOT` reuse,
//! and whole-buffer multiline regex verification.

use std::collections::{BTreeMap, HashMap, HashSet};
use std::sync::Arc;
use std::time::Instant;

use base64::Engine as _;
use merklefs_cas::CasStore;
use merklefs_delta::InodeId;
use merklefs_format::{
    EntryKind, Hash256, ProllyCursor, ENTRY_FLAG_INLINE, MAX_NAMESPACE_DEPTH,
};
use merklefs_fs::{MountInstance, OverlayChild, OverlayDir};
use parking_lot::RwLock;
use regex::bytes::Regex;
use serde::{Deserialize, Serialize};

use crate::error::IndexError;
use crate::format::{
    read_merkle_file_bytes, read_tree_entry_bytes, verify_doc_table_against_tree,
    walk_merkle_files_metadata, TreeFileEntry, ValidatedTrigramIndex, BINARY_SNIFF_BYTES,
};
use crate::planner::{compile_query, eval_plan, QueryPlan, SearchOptions};

/// Thread-safe cache of `MKTG` v1 indexes whose `DocTable` has already been verified against
/// the corresponding Merkle `DirShard` tree.
#[derive(Default)]
pub struct TrigramIndexCache {
    by_root: RwLock<HashMap<Hash256, Arc<ValidatedTrigramIndex>>>,
}

impl TrigramIndexCache {
    pub fn new() -> Arc<Self> {
        Arc::new(Self::default())
    }

    pub fn insert_verified(&self, root: Hash256, idx: Arc<ValidatedTrigramIndex>) {
        self.by_root.write().insert(root, idx);
    }

    /// Load a verified `ValidatedTrigramIndex` for `target_shard_id`:
    /// 1. In-memory verified cache
    /// 2. Local CAS (`indexes/by-root/v1/<root>` -> `indexes/blobs/<hash>`), verified against `DirShard`
    /// 3. Remote CAS RPC (`OP_GET_INDEX`), strictly validated (`MKTG` + `DocTable` vs `DirShard`)
    ///    BEFORE caching locally (so a tampered remote index can NEVER poison disk or search!)
    pub fn get_or_load_verified(
        &self,
        cas: &CasStore,
        target_shard_id: Hash256,
    ) -> Result<Option<Arc<ValidatedTrigramIndex>>, IndexError> {
        if let Some(hit) = self.by_root.read().get(&target_shard_id) {
            return Ok(Some(Arc::clone(hit)));
        }

        if let Some(raw) = cas.try_get_local_trigram_index(target_shard_id) {
            if let Ok(parsed) = ValidatedTrigramIndex::parse_and_validate(raw, Some(target_shard_id)) {
                if verify_doc_table_against_tree(cas, target_shard_id, &parsed).is_ok() {
                    let arc = Arc::new(parsed);
                    self.by_root.write().insert(target_shard_id, Arc::clone(&arc));
                    return Ok(Some(arc));
                }
            }
        }

        match cas.fetch_remote_trigram_index(target_shard_id) {
            Ok(raw) => {
                let parsed =
                    ValidatedTrigramIndex::parse_and_validate(raw.clone(), Some(target_shard_id))?;
                verify_doc_table_against_tree(cas, target_shard_id, &parsed)?;
                // Persist locally only AFTER both MKTG validation and Merkle DocTable check pass!
                let _ = cas.put_trigram_index_local(target_shard_id, &raw);
                let arc = Arc::new(parsed);
                self.by_root.write().insert(target_shard_id, Arc::clone(&arc));
                Ok(Some(arc))
            }
            Err(merklefs_cas::CasError::NotFound(_)) => Ok(None),
            Err(e) => Err(IndexError::Cas(e)),
        }
    }
}

/// Metadata-only Merkle diff between two `DirShard` roots (hydrates **0 file blobs**!).
#[derive(Debug, Default)]
pub struct MerkleTreeDiff {
    /// Relative paths present in `old_root` that were deleted or modified in `new_root`.
    pub shadowed_old_paths: HashSet<Vec<u8>>,
    /// Relative regular files added or modified in `new_root`.
    pub changed_new_files: Vec<TreeFileEntry>,
}

/// Compute a metadata-only diff between `old_root` and `new_root`, skipping every unchanged
/// directory subtree whose `DirShard` `Hash256` matches (`O(changed)` shards, 0 file blobs!).
pub fn diff_dir_trees(
    cas: &CasStore,
    old_root: Hash256,
    new_root: Hash256,
) -> Result<MerkleTreeDiff, IndexError> {
    let mut diff = MerkleTreeDiff::default();
    if old_root == new_root {
        return Ok(diff);
    }
    diff_dir_rec(cas, old_root, new_root, &[], 0, &mut diff)?;
    Ok(diff)
}

#[derive(Clone)]
struct DirChildSummary {
    kind: EntryKind,
    target_id: Hash256,
    size: u64,
    flags: u8,
    inline_data: Option<Vec<u8>>,
}

fn read_dir_children(
    cas: &CasStore,
    dir_shard_id: Hash256,
) -> Result<BTreeMap<Vec<u8>, DirChildSummary>, IndexError> {
    let mut map = BTreeMap::new();
    let mut cursor = ProllyCursor::new(dir_shard_id, cas)?;
    while let Some((leaf, idx)) = cursor.next_entry(cas)? {
        let e = leaf.entry(idx);
        if e.kind == EntryKind::RadixChild {
            continue;
        }
        let inline_data = if e.kind == EntryKind::File && (e.flags & ENTRY_FLAG_INLINE) != 0 {
            Some(e.inline_data.unwrap_or(&[]).to_vec())
        } else {
            None
        };
        map.insert(
            e.name.to_vec(),
            DirChildSummary {
                kind: e.kind,
                target_id: e.target_id,
                size: e.size,
                flags: e.flags,
                inline_data,
            },
        );
    }
    Ok(map)
}

fn diff_dir_rec(
    cas: &CasStore,
    old_dir: Hash256,
    new_dir: Hash256,
    prefix: &[u8],
    depth: usize,
    out: &mut MerkleTreeDiff,
) -> Result<(), IndexError> {
    if old_dir == new_dir {
        return Ok(());
    }
    if depth > MAX_NAMESPACE_DEPTH {
        return Err(IndexError::InvalidFormat("namespace depth exceeded in diff"));
    }

    let old_children = read_dir_children(cas, old_dir)?;
    let new_children = read_dir_children(cas, new_dir)?;

    let mut old_it = old_children.into_iter().peekable();
    let mut new_it = new_children.into_iter().peekable();

    while old_it.peek().is_some() || new_it.peek().is_some() {
        match (old_it.peek(), new_it.peek()) {
            (Some((ok, _)), Some((nk, _))) if ok == nk => {
                let (name, ov) = old_it.next().unwrap();
                let (_, nv) = new_it.next().unwrap();
                let rel = join_rel(prefix, &name);
                match (ov.kind, nv.kind) {
                    (EntryKind::Dir, EntryKind::Dir) => {
                        if ov.target_id != nv.target_id {
                            diff_dir_rec(cas, ov.target_id, nv.target_id, &rel, depth + 1, out)?;
                        }
                    }
                    (EntryKind::File, EntryKind::File) => {
                        if ov.target_id != nv.target_id
                            || ov.size != nv.size
                            || ov.flags != nv.flags
                            || ov.inline_data != nv.inline_data
                        {
                            out.shadowed_old_paths.insert(rel.clone());
                            out.changed_new_files.push(TreeFileEntry {
                                rel_path: rel,
                                target_id: nv.target_id,
                                size: nv.size,
                                entry_flags: nv.flags,
                                inline_data: nv.inline_data,
                            });
                        }
                    }
                    _ => {
                        collect_removed_subtree(cas, &rel, &ov, depth + 1, &mut out.shadowed_old_paths)?;
                        collect_added_subtree(cas, &rel, &nv, depth + 1, &mut out.changed_new_files)?;
                    }
                }
            }
            (Some((ok, _)), Some((nk, _))) if ok < nk => {
                let (name, ov) = old_it.next().unwrap();
                let rel = join_rel(prefix, &name);
                collect_removed_subtree(cas, &rel, &ov, depth + 1, &mut out.shadowed_old_paths)?;
            }
            (Some(_), None) => {
                let (name, ov) = old_it.next().unwrap();
                let rel = join_rel(prefix, &name);
                collect_removed_subtree(cas, &rel, &ov, depth + 1, &mut out.shadowed_old_paths)?;
            }
            (_, Some(_)) => {
                let (name, nv) = new_it.next().unwrap();
                let rel = join_rel(prefix, &name);
                collect_added_subtree(cas, &rel, &nv, depth + 1, &mut out.changed_new_files)?;
            }
            (None, None) => break,
        }
    }
    Ok(())
}

fn collect_removed_subtree(
    cas: &CasStore,
    rel: &[u8],
    entry: &DirChildSummary,
    depth: usize,
    shadowed: &mut HashSet<Vec<u8>>,
) -> Result<(), IndexError> {
    match entry.kind {
        EntryKind::File => {
            shadowed.insert(rel.to_vec());
        }
        EntryKind::Dir => {
            if depth > MAX_NAMESPACE_DEPTH {
                return Err(IndexError::InvalidFormat("namespace depth exceeded"));
            }
            for f in walk_merkle_files_metadata(cas, entry.target_id, false)? {
                shadowed.insert(join_rel(rel, &f.rel_path));
            }
        }
        _ => {}
    }
    Ok(())
}

fn collect_added_subtree(
    cas: &CasStore,
    rel: &[u8],
    entry: &DirChildSummary,
    depth: usize,
    added: &mut Vec<TreeFileEntry>,
) -> Result<(), IndexError> {
    match entry.kind {
        EntryKind::File => {
            added.push(TreeFileEntry {
                rel_path: rel.to_vec(),
                target_id: entry.target_id,
                size: entry.size,
                entry_flags: entry.flags,
                inline_data: entry.inline_data.clone(),
            });
        }
        EntryKind::Dir => {
            if depth > MAX_NAMESPACE_DEPTH {
                return Err(IndexError::InvalidFormat("namespace depth exceeded"));
            }
            for mut f in walk_merkle_files_metadata(cas, entry.target_id, true)? {
                f.rel_path = join_rel(rel, &f.rel_path);
                added.push(f);
            }
        }
        _ => {}
    }
    Ok(())
}

/// Normalize a user-supplied `--prefix` path (strip leading/trailing `/`, reject `.`, `..`, `//`, NUL).
pub fn normalize_prefix(raw: &[u8]) -> Result<Option<Vec<u8>>, IndexError> {
    let trimmed = raw
        .iter()
        .copied()
        .skip_while(|&b| b == b'/')
        .collect::<Vec<u8>>();
    let end = trimmed
        .iter()
        .rposition(|&b| b != b'/')
        .map(|i| i + 1)
        .unwrap_or(0);
    let p = &trimmed[..end];
    if p.is_empty() {
        return Ok(None);
    }
    if p.contains(&0) {
        return Err(IndexError::InvalidPrefix("prefix contains NUL"));
    }
    for comp in p.split(|&b| b == b'/') {
        if comp.is_empty() || comp == b"." || comp == b".." {
            return Err(IndexError::InvalidPrefix("prefix contains illegal component"));
        }
    }
    Ok(Some(p.to_vec()))
}

/// Component-boundary prefix check: `"src"` matches `"src"` and `"src/a.rs"`, NEVER `"src2/a.rs"`.
#[inline]
pub fn path_matches_prefix(path: &[u8], prefix: &[u8]) -> bool {
    path == prefix || (path.len() > prefix.len() && path.starts_with(prefix) && path[prefix.len()] == b'/')
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct SearchStats {
    pub base_docs: u32,
    pub indexed: bool,
    pub used_merkle_diff: bool,
    pub candidates_checked: usize,
    pub dirty_files_scanned: usize,
    pub blobs_opened: u64,
    pub remote_blob_faults: u64,
    pub bytes_hydrated: u64,
    pub truncated: bool,
    pub budget_exceeded: bool,
    pub base_epoch: u64,
    pub elapsed_us: u64,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct CandidateItem {
    pub path: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub path_b64: Option<String>,
    #[serde(skip)]
    pub raw_path: Vec<u8>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct CandidatesResult {
    pub candidates: Vec<CandidateItem>,
    pub stats: SearchStats,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct GrepMatch {
    pub path: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub path_b64: Option<String>,
    pub line_number: u64,
    pub line: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub line_b64: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct GrepResult {
    pub matches: Vec<GrepMatch>,
    pub stats: SearchStats,
}

#[derive(Debug, Clone)]
enum CandidateSource {
    /// Clean base/subtree file resolved from an immutable `DirShard` root at `rel_in_root`.
    MerklePath {
        root_shard_id: Hash256,
        rel_in_root: Vec<u8>,
    },
    /// Already-resolved Merkle entry (from metadata-only diff or unindexed enumeration).
    MerkleEntry(TreeFileEntry),
    /// Live overlaid/dirty file in `MountInstance`.
    LiveInode { ino: InodeId },
}

pub struct SearchEngine {
    cache: Arc<TrigramIndexCache>,
}

impl SearchEngine {
    pub fn new(cache: Arc<TrigramIndexCache>) -> Self {
        Self { cache }
    }

    pub fn cache(&self) -> &Arc<TrigramIndexCache> {
        &self.cache
    }

    /// Return a sound superset of candidate relative paths (hydrates **0 file blobs**!).
    pub fn candidates(
        &self,
        mount: &MountInstance,
        pattern: &str,
        opts: &SearchOptions,
    ) -> Result<CandidatesResult, IndexError> {
        let t0 = Instant::now();
        let (plan, _re) = compile_query(pattern, opts)?;
        let prefix = match opts.path_prefix.as_deref() {
            Some(p) => normalize_prefix(p)?,
            None => None,
        };

        let faults_before = mount.cas().stats().blob_faults;
        let snap = mount.search_overlay();
        let mut ctx = CollectCtx {
            cas: mount.cas(),
            cache: &self.cache,
            plan: &plan,
            include_binary: opts.include_binary,
            require_index: opts.require_index,
            prefix: prefix.as_deref(),
            base_docs: 0,
            indexed: true,
            used_merkle_diff: false,
            dirty_files: 0,
            candidates: BTreeMap::new(),
        };

        self.collect_root_candidates(
            &mut ctx,
            snap.base_root,
            snap.last_indexed_root,
            &[],
            &snap.root_overlay,
            true,
            mount,
        )?;

        let total = ctx.candidates.len();
        let mut truncated = false;
        let mut out = Vec::with_capacity(total.min(opts.max_candidates));
        for (raw_path, _) in ctx.candidates {
            if out.len() >= opts.max_candidates {
                truncated = true;
                break;
            }
            let (path, path_b64) = encode_lossless_bytes(&raw_path);
            out.push(CandidateItem {
                path,
                path_b64,
                raw_path,
            });
        }

        let faults_after = mount.cas().stats().blob_faults;
        Ok(CandidatesResult {
            candidates: out,
            stats: SearchStats {
                base_docs: ctx.base_docs,
                indexed: ctx.indexed,
                used_merkle_diff: ctx.used_merkle_diff,
                candidates_checked: total,
                dirty_files_scanned: ctx.dirty_files,
                blobs_opened: 0,
                remote_blob_faults: faults_after.saturating_sub(faults_before),
                bytes_hydrated: 0,
                truncated,
                budget_exceeded: false,
                base_epoch: snap.base_epoch,
                elapsed_us: t0.elapsed().as_micros() as u64,
            },
        })
    }

    /// Execute Delta-Map-aware trigram search with exact whole-buffer multiline regex verification.
    pub fn grep(
        &self,
        mount: &MountInstance,
        pattern: &str,
        opts: &SearchOptions,
    ) -> Result<GrepResult, IndexError> {
        let t0 = Instant::now();
        let (plan, re) = compile_query(pattern, opts)?;
        let prefix = match opts.path_prefix.as_deref() {
            Some(p) => normalize_prefix(p)?,
            None => None,
        };

        let faults_before = mount.cas().stats().blob_faults;
        let snap = mount.search_overlay();
        let mut ctx = CollectCtx {
            cas: mount.cas(),
            cache: &self.cache,
            plan: &plan,
            include_binary: opts.include_binary,
            require_index: opts.require_index,
            prefix: prefix.as_deref(),
            base_docs: 0,
            indexed: true,
            used_merkle_diff: false,
            dirty_files: 0,
            candidates: BTreeMap::new(),
        };

        self.collect_root_candidates(
            &mut ctx,
            snap.base_root,
            snap.last_indexed_root,
            &[],
            &snap.root_overlay,
            true,
            mount,
        )?;

        let mut matches: Vec<GrepMatch> = Vec::new();
        let mut candidates_checked = 0usize;
        let mut blobs_opened = 0u64;
        let mut bytes_hydrated = 0u64;
        let mut dirty_files_scanned = 0usize;
        let mut truncated = false;
        let mut budget_exceeded = false;

        for (rel_path, source) in ctx.candidates {
            if matches.len() >= opts.max_matches {
                truncated = true;
                break;
            }
            if bytes_hydrated >= opts.max_hydrate_bytes {
                budget_exceeded = true;
                truncated = true;
                break;
            }
            let remaining_budget = (opts.max_hydrate_bytes - bytes_hydrated)
                .min(usize::MAX as u64) as usize;

            let buf_opt: Option<Vec<u8>> = match source {
                CandidateSource::LiveInode { ino } => {
                    dirty_files_scanned += 1;
                    match mount.read_file_bytes(ino, remaining_budget)? {
                        Some((bytes, file_trunc)) => {
                            bytes_hydrated += bytes.len() as u64;
                            if file_trunc {
                                budget_exceeded = true;
                                truncated = true;
                            }
                            Some(bytes)
                        }
                        None => None, // Concurrently unlinked
                    }
                }
                CandidateSource::MerklePath {
                    root_shard_id,
                    rel_in_root,
                } => match read_merkle_file_bytes(
                    mount.cas(),
                    root_shard_id,
                    &rel_in_root,
                    remaining_budget,
                )? {
                    Some((bytes, file_trunc, b_opened, b_bytes)) => {
                        blobs_opened += b_opened;
                        bytes_hydrated += b_bytes;
                        if file_trunc {
                            budget_exceeded = true;
                            truncated = true;
                        }
                        Some(bytes)
                    }
                    None => None,
                },
                CandidateSource::MerkleEntry(entry) => {
                    let (bytes, file_trunc, b_opened, b_bytes) =
                        read_tree_entry_bytes(mount.cas(), &entry, remaining_budget)?;
                    blobs_opened += b_opened;
                    bytes_hydrated += b_bytes;
                    if file_trunc {
                        budget_exceeded = true;
                        truncated = true;
                    }
                    Some(bytes)
                }
            };

            candidates_checked += 1;
            let Some(buf) = buf_opt else {
                continue;
            };
            if !opts.include_binary && is_binary_buffer(&buf) {
                continue;
            }
            let hit_cap = verify_buffer_matches(
                &re,
                &rel_path,
                &buf,
                opts.max_matches,
                &mut matches,
            );
            if hit_cap {
                truncated = true;
                break;
            }
        }

        let faults_after = mount.cas().stats().blob_faults;
        Ok(GrepResult {
            matches,
            stats: SearchStats {
                base_docs: ctx.base_docs,
                indexed: ctx.indexed,
                used_merkle_diff: ctx.used_merkle_diff,
                candidates_checked,
                dirty_files_scanned,
                blobs_opened,
                remote_blob_faults: faults_after.saturating_sub(faults_before),
                bytes_hydrated,
                truncated,
                budget_exceeded,
                base_epoch: snap.base_epoch,
                elapsed_us: t0.elapsed().as_micros() as u64,
            },
        })
    }

    #[allow(clippy::too_many_arguments)]
    fn collect_root_candidates(
        &self,
        ctx: &mut CollectCtx<'_>,
        root_shard_id: Hash256,
        last_indexed_root: Option<Hash256>,
        mount_prefix: &[u8],
        overlay: &OverlayDir,
        is_mount_root: bool,
        mount: &MountInstance,
    ) -> Result<(), IndexError> {
        // 1. Collect candidates from the immutable Merkle root (unless completely masked by opaque_base).
        if !overlay.opaque_base {
            let direct_idx = ctx.cache.get_or_load_verified(ctx.cas, root_shard_id)?;
            if let Some(idx) = direct_idx {
                if is_mount_root {
                    ctx.base_docs = idx.doc_count();
                    mount.note_indexed_root(root_shard_id);
                }
                let doc_ids = eval_plan(&idx, ctx.plan, ctx.include_binary)?;
                for doc_id in doc_ids {
                    let doc = idx.doc(doc_id);
                    if path_blocked_by_overlay(doc.rel_path, overlay) {
                        continue;
                    }
                    let full = join_rel(mount_prefix, doc.rel_path);
                    if ctx.prefix.is_some_and(|p| !path_matches_prefix(&full, p)) {
                        continue;
                    }
                    ctx.candidates.insert(
                        full,
                        CandidateSource::MerklePath {
                            root_shard_id,
                            rel_in_root: doc.rel_path.to_vec(),
                        },
                    );
                }
            } else if is_mount_root
                && last_indexed_root.is_some_and(|r| r != root_shard_id)
                && ctx
                    .cache
                    .get_or_load_verified(ctx.cas, last_indexed_root.unwrap())?
                    .is_some()
            {
                // Post-SNAPSHOT Merkle-diff reuse: 0 unchanged blobs hydrated!
                let r_idx = last_indexed_root.unwrap();
                let idx = ctx
                    .cache
                    .get_or_load_verified(ctx.cas, r_idx)?
                    .expect("just verified");
                ctx.base_docs = idx.doc_count();
                ctx.used_merkle_diff = true;

                let diff = diff_dir_trees(ctx.cas, r_idx, root_shard_id)?;
                let doc_ids = eval_plan(&idx, ctx.plan, ctx.include_binary)?;
                for doc_id in doc_ids {
                    let doc = idx.doc(doc_id);
                    if diff.shadowed_old_paths.contains(doc.rel_path) {
                        continue;
                    }
                    if path_blocked_by_overlay(doc.rel_path, overlay) {
                        continue;
                    }
                    let full = join_rel(mount_prefix, doc.rel_path);
                    if ctx.prefix.is_some_and(|p| !path_matches_prefix(&full, p)) {
                        continue;
                    }
                    ctx.candidates.insert(
                        full,
                        CandidateSource::MerklePath {
                            root_shard_id,
                            rel_in_root: doc.rel_path.to_vec(),
                        },
                    );
                }
                for entry in diff.changed_new_files {
                    if path_blocked_by_overlay(&entry.rel_path, overlay) {
                        continue;
                    }
                    let full = join_rel(mount_prefix, &entry.rel_path);
                    if ctx.prefix.is_some_and(|p| !path_matches_prefix(&full, p)) {
                        continue;
                    }
                    ctx.candidates
                        .insert(full, CandidateSource::MerkleEntry(entry));
                }
            } else {
                // No trigram index for this root: metadata-only enumeration (0 blobs hydrated!).
                if is_mount_root && ctx.require_index {
                    return Err(IndexError::IndexNotFound(root_shard_id));
                }
                ctx.indexed = false;
                let files = walk_merkle_files_metadata(ctx.cas, root_shard_id, true)?;
                if is_mount_root {
                    ctx.base_docs = files.len() as u32;
                }
                for entry in files {
                    if path_blocked_by_overlay(&entry.rel_path, overlay) {
                        continue;
                    }
                    let full = join_rel(mount_prefix, &entry.rel_path);
                    if ctx.prefix.is_some_and(|p| !path_matches_prefix(&full, p)) {
                        continue;
                    }
                    ctx.candidates
                        .insert(full, CandidateSource::MerkleEntry(entry));
                }
            }
        }

        // 2. Recursively collect live dirty/overlaid files & bound subtrees (`rename`/`SWAP_SUBTREE`).
        self.collect_overlay_children(ctx, mount_prefix, overlay, mount)?;
        Ok(())
    }

    fn collect_overlay_children(
        &self,
        ctx: &mut CollectCtx<'_>,
        prefix: &[u8],
        overlay: &OverlayDir,
        mount: &MountInstance,
    ) -> Result<(), IndexError> {
        for (name, child) in &overlay.children {
            let full = join_rel(prefix, name);
            match child {
                OverlayChild::Hidden => {}
                OverlayChild::LiveFile { ino, .. } => {
                    if ctx.prefix.is_some_and(|p| !path_matches_prefix(&full, p)) {
                        continue;
                    }
                    ctx.dirty_files += 1;
                    ctx.candidates
                        .insert(full, CandidateSource::LiveInode { ino: *ino });
                }
                OverlayChild::PassthroughDir(sub) | OverlayChild::OpaqueDir(sub) => {
                    self.collect_overlay_children(ctx, &full, sub, mount)?;
                }
                OverlayChild::SubtreeRoot {
                    shard_id,
                    sub_overlay,
                } => {
                    self.collect_root_candidates(
                        ctx,
                        *shard_id,
                        None,
                        &full,
                        sub_overlay,
                        false,
                        mount,
                    )?;
                }
            }
        }
        Ok(())
    }
}

struct CollectCtx<'a> {
    cas: &'a CasStore,
    cache: &'a TrigramIndexCache,
    plan: &'a QueryPlan,
    include_binary: bool,
    require_index: bool,
    prefix: Option<&'a [u8]>,
    base_docs: u32,
    indexed: bool,
    used_merkle_diff: bool,
    dirty_files: usize,
    candidates: BTreeMap<Vec<u8>, CandidateSource>,
}

/// Returns `true` iff `rel_path` (relative to the `OverlayDir`'s root) is masked or replaced
/// by an entry in `overlay` (`Hidden`, `LiveFile`, `OpaqueDir`, `SubtreeRoot`, or `opaque_base`).
fn path_blocked_by_overlay(rel_path: &[u8], mut cur: &OverlayDir) -> bool {
    if cur.opaque_base {
        return true;
    }
    let mut parts = rel_path.split(|&b| b == b'/').peekable();
    while let Some(comp) = parts.next() {
        let Some(child) = cur.children.get(comp) else {
            return false;
        };
        match child {
            OverlayChild::Hidden
            | OverlayChild::LiveFile { .. }
            | OverlayChild::OpaqueDir(_)
            | OverlayChild::SubtreeRoot { .. } => return true,
            OverlayChild::PassthroughDir(sub) => {
                if sub.opaque_base {
                    return true;
                }
                cur = sub;
            }
        }
    }
    false
}

#[inline]
fn is_binary_buffer(buf: &[u8]) -> bool {
    let n = buf.len().min(BINARY_SNIFF_BYTES);
    buf[..n].contains(&0)
}

/// Whole-buffer multiline regex verifier matching `rg` line semantics (`multi_line` + `crlf`).
/// Returns `true` iff `max_matches` cap was reached.
fn verify_buffer_matches(
    re: &Regex,
    rel_path: &[u8],
    buf: &[u8],
    max_matches: usize,
    out: &mut Vec<GrepMatch>,
) -> bool {
    let mut line_no = 1u64;
    let mut scan_pos = 0usize;
    let mut last_emitted_line: Option<u64> = None;

    for m in re.find_iter(buf) {
        let start = m.start();
        while scan_pos < start {
            if buf[scan_pos] == b'\n' {
                line_no += 1;
            }
            scan_pos += 1;
        }
        if last_emitted_line == Some(line_no) {
            continue;
        }
        last_emitted_line = Some(line_no);

        // Extract line slice spanning start_line..=end_line (strips trailing '\r' / '\n').
        let line_start = buf[..start]
            .iter()
            .rposition(|&b| b == b'\n')
            .map(|i| i + 1)
            .unwrap_or(0);
        let end_anchor = if m.end() > m.start() {
            m.end() - 1
        } else {
            m.start()
        };
        let mut line_end = buf[end_anchor..]
            .iter()
            .position(|&b| b == b'\n')
            .map(|i| end_anchor + i)
            .unwrap_or(buf.len());
        if line_end > line_start && buf[line_end - 1] == b'\r' {
            line_end -= 1;
        }

        let (path, path_b64) = encode_lossless_bytes(rel_path);
        let (line, line_b64) = encode_lossless_bytes(&buf[line_start..line_end]);
        out.push(GrepMatch {
            path,
            path_b64,
            line_number: line_no,
            line,
            line_b64,
        });
        if out.len() >= max_matches {
            return true;
        }
    }
    false
}

fn encode_lossless_bytes(bytes: &[u8]) -> (String, Option<String>) {
    match std::str::from_utf8(bytes) {
        Ok(s) => (s.to_string(), None),
        Err(_) => (
            String::from_utf8_lossy(bytes).into_owned(),
            Some(base64::engine::general_purpose::STANDARD.encode(bytes)),
        ),
    }
}

fn join_rel(prefix: &[u8], name: &[u8]) -> Vec<u8> {
    if prefix.is_empty() {
        name.to_vec()
    } else {
        let mut out = Vec::with_capacity(prefix.len() + 1 + name.len());
        out.extend_from_slice(prefix);
        out.push(b'/');
        out.extend_from_slice(name);
        out
    }
}
