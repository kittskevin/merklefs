//! Thread-safe portable `MountInstance` implementing all VFS operations, CoW copy-up,
//! pinned `readdir` merge cursors, `SNAPSHOT`/`ADVANCE_BASE`, and `SWAP_SUBTREE`.

use std::collections::{BTreeMap, HashMap, HashSet};
use std::fs::File;
use std::os::unix::fs::FileExt;
use std::path::PathBuf;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Weak};
use std::time::Instant;

use merklefs_cas::{CasFd, CasStore, ObjectKind};
use merklefs_delta::{
    validate_mount_id, DeltaEntry, DeltaLayer, FileBacking, FrozenInode, FrozenLayer, InodeAttrs,
    InodeId, InodeRecord, InodeState, PromotedFileTarget, RebasePlan, ScratchManager, ROOT_INO,
    SYNTHETIC_INO_BIT,
};
use merklefs_format::{
    lookup_prolly_dir, validate_entry_name, EntryKind, Hash256, ProllyCursor, ValidatedShard,
    ENTRY_FLAG_CHUNKED, ENTRY_FLAG_INLINE, MAX_EXTENT_CHUNKS, MAX_NAMESPACE_DEPTH,
};
use parking_lot::{Mutex, RwLock};

use crate::error::FsError;
use crate::snapshot::{find_inline_off, materialize_snapshot};

#[derive(Debug, Clone)]
pub struct MountConfig {
    pub mount_id: String,
    pub root_shard_id: Hash256,
    pub scratch_root: PathBuf,
    pub read_only: bool,
}

#[derive(Debug, Clone)]
pub struct DirEntryView {
    pub ino: InodeId,
    pub cookie: u64,
    pub kind: EntryKind,
    pub name: Vec<u8>,
}

/// Pinned directory listing handle created on `opendir` and freed on `releasedir`.
/// Uses monotonic non-zero cookies (`1` = `.`, `2` = `..`, `>= 3` = entries) so `rm -rf`
/// and concurrent `create`/`unlink`/`ADVANCE_BASE` never skip entries or loop forever.
#[derive(Debug)]
pub struct DirHandle {
    entries: Vec<DirEntryView>,
}

impl DirHandle {
    pub fn read_from_cookie(&self, cookie: u64, max_entries: usize) -> &[DirEntryView] {
        let start = cookie as usize;
        if start >= self.entries.len() {
            return &[];
        }
        let end = (start + max_entries).min(self.entries.len());
        &self.entries[start..end]
    }
}

/// Resolved read/write backing returned to a frontend (such as `merklefs-fuse`) on `open()`.
pub enum OpenFileBacking {
    Inline {
        shard: Arc<ValidatedShard>,
        inline_off: u32,
        size: u32,
    },
    CasBlob {
        cas_fd: CasFd,
        content_id: Hash256,
        size: u64,
    },
    Chunked,
    DirtyScratch {
        file: Arc<File>,
    },
}

#[derive(Debug, Clone)]
pub struct SnapshotResult {
    pub new_root_shard_id: Hash256,
    pub seal_us: u64,
    pub materialize_us: u64,
    pub advance_us: u64,
    pub changed_files: usize,
}

#[derive(Debug, Clone)]
pub struct SwapResult {
    pub parent_ino: InodeId,
    pub leaf_name: Vec<u8>,
    pub new_subtree_ino: InodeId,
}

/// Lock-free, root-reachable snapshot of a mount's CoW Delta Map for `merklefs-index`.
/// Captured in a single brief read lock (`MountInstance::search_overlay`) with zero CAS I/O.
#[derive(Debug, Clone)]
pub struct SearchOverlaySnapshot {
    pub base_root: Hash256,
    pub last_indexed_root: Option<Hash256>,
    pub base_epoch: u64,
    pub dirty_gen: u64,
    pub root_overlay: OverlayDir,
}

#[derive(Debug, Clone, Default)]
pub struct OverlayDir {
    /// If true, base `DirShard` entries at this directory are completely masked.
    pub opaque_base: bool,
    /// Merged child overrides following exact `MountInstance` precedence
    /// (`active` > `active.opaque` > `frozen` > `frozen.opaque` > live `dentries`).
    pub children: BTreeMap<Vec<u8>, OverlayChild>,
}

#[derive(Debug, Clone)]
pub enum OverlayChild {
    /// Whiteout or symlink: masks any base file OR entire base subtree at this component.
    Hidden,
    /// Live regular file edited in-place (`dirty_inodes`), created, overwritten, or renamed here.
    LiveFile { ino: InodeId, size: u64 },
    /// Normal base directory with overlaid/dirty descendants inside it.
    PassthroughDir(OverlayDir),
    /// Newly created / recreated opaque directory (blocks all base descendants).
    OpaqueDir(OverlayDir),
    /// Mounted/renamed/swapped subtree (`SubtreeBind`): masks old base at this component,
    /// queries LIVE `shard_id` at this prefix, and applies `sub_overlay` to nested deltas.
    SubtreeRoot {
        shard_id: Hash256,
        sub_overlay: OverlayDir,
    },
}

#[derive(Debug, Clone, Default)]
pub struct MountStats {
    pub base_epoch: u64,
    pub instantiated_inodes: usize,
    pub active_dirty_entries: usize,
    pub has_frozen_snapshot: bool,
    pub cow_reflinks: u64,
    pub cow_copies: u64,
}

struct MountInner {
    base_root: Hash256,
    last_indexed_root: Option<Hash256>,
    base_epoch: u64,
    dirty_gen: u64,
    next_frozen_gen: u64,
    active: DeltaLayer,
    frozen: Option<Arc<FrozenLayer>>,
    inodes: HashMap<InodeId, InodeRecord>,
    /// Instantiated `(parent_ino, name) -> ino` index ensuring single-flight identity
    /// and `st_ino` preservation across `ADVANCE_BASE`.
    dentries: HashMap<(InodeId, Vec<u8>), InodeId>,
    /// Full reverse ancestry for all instantiated dirs and dirty nodes.
    parent_of: HashMap<InodeId, (InodeId, Vec<u8>)>,
    /// Per-directory mutation generation bumped on any child entry change under that directory.
    dir_gens: HashMap<InodeId, u64>,
    /// Deterministic base inode slot table keyed by `(parent_ino, leaf_shard_id)`.
    shard_slots: HashMap<(InodeId, Hash256), u32>,
    next_shard_slot: u32,
    next_synthetic_ino: u64,
}

impl MountInner {
    fn alloc_synthetic_ino(&mut self) -> InodeId {
        let seq = self.next_synthetic_ino;
        self.next_synthetic_ino += 1;
        SYNTHETIC_INO_BIT | seq
    }

    fn deterministic_base_ino(
        &mut self,
        parent_ino: InodeId,
        leaf_id: Hash256,
        entry_idx: usize,
    ) -> InodeId {
        let slot = *self
            .shard_slots
            .entry((parent_ino, leaf_id))
            .or_insert_with(|| {
                let s = self.next_shard_slot;
                self.next_shard_slot += 1;
                s
            });
        // Keep high bit 0 (non-synthetic) and avoid ROOT_INO (1).
        let candidate = ((slot as u64) << 32) | ((entry_idx as u64) + 2);
        debug_assert!(candidate != ROOT_INO && (candidate & SYNTHETIC_INO_BIT) == 0);
        candidate
    }

    fn resolve_overlay_entry(&self, parent_ino: InodeId, name: &[u8]) -> OverlayLookup {
        let key = (parent_ino, name.to_vec());
        if let Some(ent) = self.active.entries.get(&key) {
            return match ent {
                DeltaEntry::Whiteout => OverlayLookup::Whiteout,
                DeltaEntry::Present(ino) | DeltaEntry::SubtreeBind { ino, .. } => {
                    OverlayLookup::Found(*ino)
                }
            };
        }
        if self.active.opaque_dirs.contains(&parent_ino) {
            return OverlayLookup::OpaqueStop;
        }
        if let Some(ref frozen) = self.frozen {
            if let Some(ent) = frozen.entries.get(&key) {
                return match ent {
                    DeltaEntry::Whiteout => OverlayLookup::Whiteout,
                    DeltaEntry::Present(ino) | DeltaEntry::SubtreeBind { ino, .. } => {
                        OverlayLookup::Found(*ino)
                    }
                };
            }
            if frozen.opaque_dirs.contains(&parent_ino) {
                return OverlayLookup::OpaqueStop;
            }
        }
        OverlayLookup::Fallthrough
    }

    fn base_shard_of(&self, dir_ino: InodeId) -> Result<Option<Hash256>, FsError> {
        let rec = self.inodes.get(&dir_ino).ok_or(FsError::NotFound)?;
        match &rec.state {
            InodeState::Dir { base_shard, .. } => Ok(*base_shard),
            _ => Err(FsError::NotDir),
        }
    }

    fn dir_gen(&self, dir_ino: InodeId) -> u64 {
        self.dir_gens.get(&dir_ino).copied().unwrap_or(0)
    }

    fn frozen_gen(&self) -> Option<u64> {
        self.frozen.as_ref().map(|f| f.frozen_gen)
    }

    fn dir_state_token(&self, dir_ino: InodeId) -> (u64, u64, Option<u64>) {
        (self.base_epoch, self.dir_gen(dir_ino), self.frozen_gen())
    }

    /// Resolve `(parent_ino, name)` against in-memory state only (overlay + instantiated `dentries`).
    /// Returns:
    /// - `Ok(Ok(Some(ino)))` if definitely present and live (`!unlinked`)
    /// Look up a cached dentry only if its inode is still live AND its `parent_of` reverse edge
    /// still matches `(parent_ino, name)` (prevents stale alias hits after rename/rebase).
    fn dentry_live_ino(&self, parent_ino: InodeId, name: &[u8]) -> Option<InodeId> {
        let &ino = self.dentries.get(&(parent_ino, name.to_vec()))?;
        let rec = self.inodes.get(&ino)?;
        if rec.unlinked {
            return None;
        }
        let (p, n) = self.parent_of.get(&ino)?;
        if *p == parent_ino && n.as_slice() == name {
            Some(ino)
        } else {
            None
        }
    }

    /// - `Ok(Ok(None))` if definitely absent (`Whiteout`, `OpaqueStop`, or no `base_shard`)
    /// - `Ok(Err(base_shard))` if it fell through to an uninstantiated `base_shard`
    fn resolve_live_in_memory(
        &self,
        parent_ino: InodeId,
        name: &[u8],
    ) -> Result<Result<Option<InodeId>, Hash256>, FsError> {
        let parent_rec = self.inodes.get(&parent_ino).ok_or(FsError::NotFound)?;
        if parent_rec.unlinked {
            return Err(FsError::NotFound);
        }
        let base_shard = match &parent_rec.state {
            InodeState::Dir { base_shard, .. } => *base_shard,
            _ => return Err(FsError::NotDir),
        };
        match self.resolve_overlay_entry(parent_ino, name) {
            OverlayLookup::Found(ino) => match self.inodes.get(&ino) {
                Some(rec) if !rec.unlinked => Ok(Ok(Some(ino))),
                _ => Ok(Ok(None)),
            },
            OverlayLookup::Whiteout | OverlayLookup::OpaqueStop => Ok(Ok(None)),
            OverlayLookup::Fallthrough => {
                if let Some(ino) = self.dentry_live_ino(parent_ino, name) {
                    return Ok(Ok(Some(ino)));
                }
                match base_shard {
                    Some(sid) => Ok(Err(sid)),
                    None => Ok(Ok(None)),
                }
            }
        }
    }

    /// Verify `dir_ino` is a live directory reachable from `ROOT_INO` via live parent bindings,
    /// optionally rejecting any encounter with `forbid_ancestor` (cycle check for dir rename).
    fn check_dir_reachable_from_root(
        &self,
        dir_ino: InodeId,
        forbid_ancestor: Option<InodeId>,
    ) -> Result<(), FsError> {
        let mut cur = dir_ino;
        let mut hops = 0usize;
        loop {
            if forbid_ancestor == Some(cur) {
                return Err(FsError::InvalidArg(
                    "cannot rename directory into its own descendant",
                ));
            }
            let Some(rec) = self.inodes.get(&cur) else {
                return Err(FsError::NotFound);
            };
            if rec.unlinked {
                return Err(FsError::NotFound);
            }
            if rec.state.kind() != EntryKind::Dir {
                return Err(FsError::NotDir);
            }
            if cur == ROOT_INO {
                return Ok(());
            }
            if hops > MAX_NAMESPACE_DEPTH * 2 {
                return Err(FsError::InvalidArg("namespace depth exceeded"));
            }
            let Some((parent, name)) = self.parent_of.get(&cur) else {
                return Err(FsError::NotFound);
            };
            match self.resolve_live_in_memory(*parent, name)? {
                Ok(Some(resolved)) if resolved == cur => {}
                _ => return Err(FsError::NotFound),
            }
            cur = *parent;
            hops += 1;
        }
    }

    fn bump_dir_mtime(&mut self, dir_ino: InodeId) {
        self.dirty_gen = self.dirty_gen.wrapping_add(1);
        let gen = self.dir_gens.entry(dir_ino).or_insert(0);
        *gen = gen.wrapping_add(1);
        let now = InodeAttrs::now_ns();
        if let Some(rec) = self.inodes.get_mut(&dir_ino) {
            rec.state.attrs_mut().mtime_ns = now;
            if let InodeState::Dir { meta_dirty, .. } = &mut rec.state {
                *meta_dirty = true;
            }
            self.active.dirty_inodes.insert(dir_ino);
        }
    }
}

enum OverlayLookup {
    Found(InodeId),
    Whiteout,
    OpaqueStop,
    Fallthrough,
}

enum LookupResolution {
    Found { ino: InodeId, kind: EntryKind },
    /// Confirmed absent in memory, and if `Some(sid)`, confirmed absent in immutable `DirShard(sid)`.
    Absent { checked_base_shard: Option<Hash256> },
}

enum DirEmptyCheck {
    NotEmpty,
    Empty { token: (u64, u64, Option<u64>) },
}

enum WritableFilePrep {
    Scratch { file: Arc<File>, generation: u64 },
    Chunked,
}

pub struct MountInstance {
    cfg: MountConfig,
    cas: Arc<CasStore>,
    scratch: ScratchManager,
    inner: RwLock<MountInner>,
    /// Serializes snapshot commit (generation validation + optional `pin_root` + `advance_base`)
    /// against `abort_snapshot` and competing advances so an aborted snapshot can never overwrite
    /// a newer named pin. Strict lock order: `snapshot_commit_lock` -> `io_gate` -> per-inode -> `inner`.
    snapshot_commit_lock: Mutex<()>,
    /// Read-held by in-flight file data mutations (`write`, `truncate`, CoW on `open_handle`);
    /// write-held by `seal_snapshot` so snapshots never clone half-done writes.
    io_gate: RwLock<()>,
    /// Per-inode serialization for file data mutations (`write` / `write_chunked` / `truncate`).
    /// Strict lock order: `io_gate` -> per-inode lock -> `inner` (`inode_io_locks` is a leaf lock).
    inode_io_locks: Mutex<HashMap<InodeId, Weak<Mutex<()>>>>,
    /// Optional frontend callback invoked outside locks when `advance_base` promotes file inodes.
    invalidation_hook: Mutex<Option<Arc<dyn Fn(&[InodeId]) + Send + Sync>>>,
    cow_reflinks: AtomicU64,
    cow_copies: AtomicU64,
}

impl MountInstance {
    pub fn new(cfg: MountConfig, cas: Arc<CasStore>) -> Result<Arc<Self>, FsError> {
        validate_mount_id(&cfg.mount_id).map_err(FsError::InvalidArg)?;
        // Validate root shard exists and is readable.
        let _ = cas.ensure_dir_shard(cfg.root_shard_id)?;
        let scratch = ScratchManager::new(&cfg.scratch_root, &cfg.mount_id)?;

        let mut inodes = HashMap::new();
        inodes.insert(
            ROOT_INO,
            InodeRecord::new(
                ROOT_INO,
                InodeState::Dir {
                    base_shard: Some(cfg.root_shard_id),
                    attrs: InodeAttrs::dir(0o755, InodeAttrs::now_ns()),
                    meta_dirty: false,
                },
            ),
        );

        let inner = MountInner {
            base_root: cfg.root_shard_id,
            last_indexed_root: Some(cfg.root_shard_id),
            base_epoch: 1,
            dirty_gen: 1,
            next_frozen_gen: 1,
            active: DeltaLayer::default(),
            frozen: None,
            inodes,
            dentries: HashMap::new(),
            parent_of: HashMap::new(),
            dir_gens: HashMap::new(),
            shard_slots: HashMap::new(),
            next_shard_slot: 1,
            next_synthetic_ino: 2,
        };

        Ok(Arc::new(Self {
            cfg,
            cas,
            scratch,
            inner: RwLock::new(inner),
            snapshot_commit_lock: Mutex::new(()),
            io_gate: RwLock::new(()),
            inode_io_locks: Mutex::new(HashMap::new()),
            invalidation_hook: Mutex::new(None),
            cow_reflinks: AtomicU64::new(0),
            cow_copies: AtomicU64::new(0),
        }))
    }

    /// Register or clear a frontend invalidation callback invoked (outside mount locks)
    /// whenever `advance_base` promotes file inodes to new base backings.
    pub fn set_invalidation_hook(&self, hook: Option<Arc<dyn Fn(&[InodeId]) + Send + Sync>>) {
        *self.invalidation_hook.lock() = hook;
    }

    fn inode_io_lock(&self, ino: InodeId) -> Arc<Mutex<()>> {
        let mut locks = self.inode_io_locks.lock();
        if let Some(existing) = locks.get(&ino).and_then(|w| w.upgrade()) {
            return existing;
        }
        let lock = Arc::new(Mutex::new(()));
        locks.insert(ino, Arc::downgrade(&lock));
        if locks.len() > 1024 && locks.len().is_power_of_two() {
            locks.retain(|_, w| w.strong_count() > 0);
        }
        lock
    }

    pub fn mount_id(&self) -> &str {
        &self.cfg.mount_id
    }

    pub fn cas(&self) -> &Arc<CasStore> {
        &self.cas
    }

    pub fn read_only(&self) -> bool {
        self.cfg.read_only
    }

    pub fn base_root(&self) -> Hash256 {
        self.inner.read().base_root
    }

    pub fn stats(&self) -> MountStats {
        let g = self.inner.read();
        MountStats {
            base_epoch: g.base_epoch,
            instantiated_inodes: g.inodes.len(),
            active_dirty_entries: g.active.entries.len(),
            has_frozen_snapshot: g.frozen.is_some(),
            cow_reflinks: self.cow_reflinks.load(Ordering::Relaxed),
            cow_copies: self.cow_copies.load(Ordering::Relaxed),
        }
    }

    /// Unified, lock-free-across-faults `lookup(parent_ino, name)` returning `(ino, attrs)`.
    pub fn lookup(&self, parent_ino: InodeId, name: &[u8]) -> Result<(InodeId, InodeAttrs), FsError> {
        validate_entry_name(name).map_err(|_| FsError::InvalidArg("invalid filename"))?;

        loop {
            let (epoch, base_shard) = {
                let g = self.inner.read();
                if !matches!(g.inodes.get(&parent_ino).map(|r| r.state.kind()), Some(EntryKind::Dir)) {
                    return Err(if g.inodes.contains_key(&parent_ino) {
                        FsError::NotDir
                    } else {
                        FsError::NotFound
                    });
                }
                match g.resolve_overlay_entry(parent_ino, name) {
                    OverlayLookup::Found(ino) => {
                        let rec = g.inodes.get(&ino).ok_or(FsError::NotFound)?;
                        return Ok((ino, rec.live_attrs()));
                    }
                    OverlayLookup::Whiteout | OverlayLookup::OpaqueStop => {
                        return Err(FsError::NotFound);
                    }
                    OverlayLookup::Fallthrough => {
                        if let Some(ino) = g.dentry_live_ino(parent_ino, name) {
                            let rec = g.inodes.get(&ino).ok_or(FsError::NotFound)?;
                            return Ok((ino, rec.live_attrs()));
                        }
                        (g.base_epoch, g.base_shard_of(parent_ino)?)
                    }
                }
            };

            let Some(shard_id) = base_shard else {
                return Err(FsError::NotFound);
            };

            // Fault shard outside the mount lock!
            let Some((leaf, entry_idx)) = lookup_prolly_dir(shard_id, name, self.cas.as_ref())? else {
                return Err(FsError::NotFound);
            };
            let entry_ref = leaf.entry(entry_idx);
            let inline_off = find_inline_off(&leaf, entry_idx);

            // Pre-load ExtentShard outside the mount lock if chunked.
            let extent = if entry_ref.kind == EntryKind::File
                && (entry_ref.flags & ENTRY_FLAG_CHUNKED) != 0
            {
                Some(
                    self.cas
                        .ensure_extent_shard(entry_ref.target_id, Some(entry_ref.size))?,
                )
            } else {
                None
            };

            // Re-acquire write lock, verify epoch/overlay hasn't raced, and instantiate atomically.
            let mut g = self.inner.write();
            if g.base_epoch != epoch {
                continue;
            }
            match g.resolve_overlay_entry(parent_ino, name) {
                OverlayLookup::Found(ino) => {
                    let rec = g.inodes.get(&ino).ok_or(FsError::NotFound)?;
                    return Ok((ino, rec.live_attrs()));
                }
                OverlayLookup::Whiteout | OverlayLookup::OpaqueStop => {
                    return Err(FsError::NotFound);
                }
                OverlayLookup::Fallthrough => {}
            }
            if let Some(existing_ino) = g.dentry_live_ino(parent_ino, name) {
                let rec = g.inodes.get(&existing_ino).ok_or(FsError::NotFound)?;
                return Ok((existing_ino, rec.live_attrs()));
            }

            let ino = g.deterministic_base_ino(parent_ino, leaf.id(), entry_idx);
            let state = match entry_ref.kind {
                EntryKind::Dir => InodeState::Dir {
                    base_shard: Some(entry_ref.target_id),
                    attrs: InodeAttrs::dir(entry_ref.mode, entry_ref.mtime_ns),
                    meta_dirty: false,
                },
                EntryKind::Symlink => InodeState::Symlink {
                    target: Arc::from(entry_ref.inline_data.unwrap_or(&[])),
                    attrs: InodeAttrs::symlink(entry_ref.size, entry_ref.mtime_ns),
                },
                EntryKind::File => {
                    let attrs = InodeAttrs::file(entry_ref.mode, entry_ref.size, entry_ref.mtime_ns);
                    let backing = if (entry_ref.flags & ENTRY_FLAG_INLINE) != 0 {
                        FileBacking::BaseInline {
                            shard: Arc::clone(&leaf),
                            inline_off,
                            size: entry_ref.size as u32,
                            content_id: entry_ref.target_id,
                        }
                    } else if let Some(ext) = extent {
                        FileBacking::Chunked {
                            base_extent: ext,
                            dirty_chunks: HashMap::new(),
                            logical_size: entry_ref.size,
                            base_valid_len: entry_ref.size,
                        }
                    } else {
                        FileBacking::BaseBlob {
                            content_id: entry_ref.target_id,
                            size: entry_ref.size,
                        }
                    };
                    InodeState::File {
                        backing,
                        attrs,
                        meta_dirty: false,
                    }
                }
                EntryKind::RadixChild => return Err(FsError::InvalidArg("unexpected RadixChild")),
            };

            let attrs = state.attrs();
            g.inodes.insert(ino, InodeRecord::new(ino, state));
            g.dentries.insert((parent_ino, name.to_vec()), ino);
            g.parent_of.insert(ino, (parent_ino, name.to_vec()));
            return Ok((ino, attrs));
        }
    }

    pub fn inc_lookup(&self, ino: InodeId) {
        if let Some(rec) = self.inner.write().inodes.get_mut(&ino) {
            rec.nlookup = rec.nlookup.saturating_add(1);
        }
    }

    pub fn forget(&self, ino: InodeId, nlookup: u64) {
        if ino == ROOT_INO {
            return;
        }
        let mut scratch_to_remove: Vec<PathBuf> = Vec::new();
        {
            let mut g = self.inner.write();
            if let Some(rec) = g.inodes.get_mut(&ino) {
                rec.nlookup = rec.nlookup.saturating_sub(nlookup);
                if rec.unlinked && rec.nlookup == 0 && rec.open_handles == 0 {
                    if let Some(removed) = g.inodes.remove(&ino) {
                        collect_scratch_paths(&removed.state, &mut scratch_to_remove);
                        g.dir_gens.remove(&ino);
                    }
                }
            }
        }
        for p in scratch_to_remove {
            self.scratch.remove_scratch_file(&p);
        }
    }

    pub fn open_handle(&self, ino: InodeId, writable: bool, truncate: bool) -> Result<OpenFileBacking, FsError> {
        if writable || truncate {
            if self.cfg.read_only {
                return Err(FsError::ReadOnly);
            }
            if truncate {
                self.truncate_file_internal(ino, 0)?;
            } else {
                let _io_guard = self.io_gate.read();
                let ino_lock = self.inode_io_lock(ino);
                let _ino_guard = ino_lock.lock();
                let _ = self.prepare_writable_file_locked(ino, false)?;
            }
        }

        let backing_snapshot = {
            let mut g = self.inner.write();
            let rec = g.inodes.get_mut(&ino).ok_or(FsError::NotFound)?;
            match &rec.state {
                InodeState::File { backing, .. } => {
                    rec.open_handles += 1;
                    backing.clone()
                }
                InodeState::Dir { .. } => return Err(FsError::IsDir),
                InodeState::Symlink { .. } => return Err(FsError::InvalidArg("cannot open symlink")),
            }
        };

        match backing_snapshot {
            FileBacking::BaseInline {
                shard,
                inline_off,
                size,
                ..
            } => Ok(OpenFileBacking::Inline {
                shard,
                inline_off,
                size,
            }),
            FileBacking::BaseBlob { content_id, size } => {
                match self.cas.ensure_blob(content_id) {
                    Ok(cas_fd) => Ok(OpenFileBacking::CasBlob {
                        cas_fd,
                        content_id,
                        size,
                    }),
                    Err(e) => {
                        self.release_handle(ino);
                        Err(FsError::Cas(e))
                    }
                }
            }
            FileBacking::Chunked { .. } => Ok(OpenFileBacking::Chunked),
            FileBacking::DirtyScratch { file, .. } => Ok(OpenFileBacking::DirtyScratch { file }),
        }
    }

    pub fn release_handle(&self, ino: InodeId) {
        let mut scratch_to_remove: Vec<PathBuf> = Vec::new();
        {
            let mut g = self.inner.write();
            if let Some(rec) = g.inodes.get_mut(&ino) {
                rec.open_handles = rec.open_handles.saturating_sub(1);
                if rec.unlinked && rec.nlookup == 0 && rec.open_handles == 0 {
                    if let Some(removed) = g.inodes.remove(&ino) {
                        collect_scratch_paths(&removed.state, &mut scratch_to_remove);
                        g.dir_gens.remove(&ino);
                    }
                }
            }
        }
        for p in scratch_to_remove {
            self.scratch.remove_scratch_file(&p);
        }
    }

    /// O(1) check whether an inode is an unmodified immutable base file (safe for 60s `attr_timeout` on `--rw`).
    fn is_immutable_base_file_locked(g: &MountInner, ino: InodeId) -> bool {
        if g.active.dirty_inodes.contains(&ino) {
            return false;
        }
        let Some(rec) = g.inodes.get(&ino) else {
            return false;
        };
        if rec.unlinked {
            return false;
        }
        matches!(
            rec.state,
            InodeState::File {
                backing: FileBacking::BaseBlob { .. } | FileBacking::BaseInline { .. },
                meta_dirty: false,
                ..
            }
        )
    }

    /// Atomic `(ino, attrs, is_immutable_base_file)` lookup under one lock snapshot.
    pub fn lookup_with_cacheability(
        &self,
        parent_ino: InodeId,
        name: &[u8],
    ) -> Result<(InodeId, InodeAttrs, bool), FsError> {
        let (ino, _) = self.lookup(parent_ino, name)?;
        let g = self.inner.read();
        let rec = g.inodes.get(&ino).ok_or(FsError::NotFound)?;
        let imm = Self::is_immutable_base_file_locked(&g, ino);
        Ok((ino, rec.live_attrs(), imm))
    }

    /// Pin-first local-only lookup (NEVER triggers remote `ObjectFetcher`).
    /// Returns `Ok(None)` when a required shard or extent is missing locally (`WouldFault`).
    pub fn try_lookup_local_only(
        &self,
        parent_ino: InodeId,
        name: &[u8],
    ) -> Result<Option<(InodeId, InodeAttrs, bool)>, FsError> {
        validate_entry_name(name).map_err(|_| FsError::InvalidArg("invalid filename"))?;
        let base_shard = {
            let g = self.inner.read();
            if !matches!(g.inodes.get(&parent_ino).map(|r| r.state.kind()), Some(EntryKind::Dir)) {
                return Err(if g.inodes.contains_key(&parent_ino) {
                    FsError::NotDir
                } else {
                    FsError::NotFound
                });
            }
            match g.resolve_overlay_entry(parent_ino, name) {
                OverlayLookup::Found(ino) => {
                    let rec = g.inodes.get(&ino).ok_or(FsError::NotFound)?;
                    let imm = Self::is_immutable_base_file_locked(&g, ino);
                    return Ok(Some((ino, rec.live_attrs(), imm)));
                }
                OverlayLookup::Whiteout | OverlayLookup::OpaqueStop => {
                    return Err(FsError::NotFound);
                }
                OverlayLookup::Fallthrough => {
                    if let Some(ino) = g.dentry_live_ino(parent_ino, name) {
                        let rec = g.inodes.get(&ino).ok_or(FsError::NotFound)?;
                        let imm = Self::is_immutable_base_file_locked(&g, ino);
                        return Ok(Some((ino, rec.live_attrs(), imm)));
                    }
                    g.base_shard_of(parent_ino)?
                }
            }
        };

        let Some(root_sid) = base_shard else {
            return Err(FsError::NotFound);
        };
        // Walk Prolly shards using strictly local-only reads.
        let mut cur = match self.cas.try_get_local_dir_shard(root_sid) {
            Some(s) => s,
            None => return Ok(None),
        };
        while cur.is_radix_internal() {
            let idx = cur.partition_point_le(name);
            if idx == 0 {
                return Err(FsError::NotFound);
            }
            let cid = cur.entry(idx - 1).target_id;
            cur = match self.cas.try_get_local_dir_shard(cid) {
                Some(s) => s,
                None => return Ok(None),
            };
        }
        if let Some(idx) = cur.binary_search_index(name) {
            let e = cur.entry(idx);
            if e.kind == EntryKind::File
                && (e.flags & ENTRY_FLAG_CHUNKED) != 0
                && self
                    .cas
                    .try_get_local_extent_shard(e.target_id, Some(e.size))
                    .is_none()
            {
                return Ok(None);
            }
            // All required metadata shards are verified cached locally; run normal instantiation!
            return self.lookup_with_cacheability(parent_ino, name).map(Some);
        }
        Err(FsError::NotFound)
    }

    /// Pin-first local-only `open_handle` (returns `Ok(None)` = `WouldFault` if a remote blob is missing).
    pub fn try_open_handle_local_only(
        &self,
        ino: InodeId,
        writable: bool,
        truncate: bool,
    ) -> Result<Option<OpenFileBacking>, FsError> {
        if writable || truncate {
            if self.cfg.read_only {
                return Err(FsError::ReadOnly);
            }
            if !truncate {
                let needs_remote_cow = {
                    let g = self.inner.read();
                    match g.inodes.get(&ino).map(|r| &r.state) {
                        Some(InodeState::File {
                            backing: FileBacking::BaseBlob { content_id, .. },
                            ..
                        }) => self.cas.try_open_local_blob(*content_id).is_none(),
                        _ => false,
                    }
                };
                if needs_remote_cow {
                    return Ok(None);
                }
            }
            return self.open_handle(ino, writable, truncate).map(Some);
        }

        let backing = {
            let g = self.inner.read();
            let rec = g.inodes.get(&ino).ok_or(FsError::NotFound)?;
            match &rec.state {
                InodeState::File { backing, .. } => backing.clone(),
                InodeState::Dir { .. } => return Err(FsError::IsDir),
                InodeState::Symlink { .. } => return Err(FsError::InvalidArg("cannot open symlink")),
            }
        };
        if let FileBacking::BaseBlob { content_id, size } = backing {
            let Some(cas_fd) = self.cas.try_open_local_blob(content_id) else {
                return Ok(None);
            };
            let mut g = self.inner.write();
            let Some(rec) = g.inodes.get_mut(&ino) else {
                return Err(FsError::NotFound);
            };
            if !rec.unlinked
                && matches!(
                    &rec.state,
                    InodeState::File {
                        backing: FileBacking::BaseBlob {
                            content_id: cur_id,
                            size: cur_size,
                        },
                        ..
                    } if *cur_id == content_id && *cur_size == size
                )
            {
                rec.open_handles += 1;
                return Ok(Some(OpenFileBacking::CasBlob {
                    cas_fd,
                    content_id,
                    size,
                }));
            }
            // Backing changed concurrently (e.g., CoW to DirtyScratch, advance_base, or unlink);
            // fall through to `open_handle`.
            return Ok(None);
        }
        self.open_handle(ino, false, false).map(Some)
    }

    /// Pin-first local-only `read` (returns `Ok(None)` = `WouldFault` if blob/chunk isn't local yet).
    pub fn try_read_local_only(
        &self,
        ino: InodeId,
        offset: u64,
        len: usize,
    ) -> Result<Option<Vec<u8>>, FsError> {
        let backing = {
            let g = self.inner.read();
            let rec = g.inodes.get(&ino).ok_or(FsError::NotFound)?;
            match &rec.state {
                InodeState::File { backing, .. } => backing.clone(),
                InodeState::Dir { .. } => return Err(FsError::IsDir),
                InodeState::Symlink { .. } => return Err(FsError::InvalidArg("cannot read symlink")),
            }
        };
        match backing {
            FileBacking::BaseInline { .. } | FileBacking::DirtyScratch { .. } => {
                self.read(ino, offset, len).map(Some)
            }
            FileBacking::BaseBlob { content_id, size } => {
                if offset >= size {
                    return Ok(Some(Vec::new()));
                }
                let Some(cas_fd) = self.cas.try_open_local_blob(content_id) else {
                    return Ok(None);
                };
                let want = ((size - offset) as usize).min(len);
                let mut buf = vec![0u8; want];
                let n = read_full_at(cas_fd.file(), &mut buf, offset)?;
                buf.truncate(n);
                Ok(Some(buf))
            }
            FileBacking::Chunked { .. } => Ok(None),
        }
    }

    /// Atomic `(attrs, is_immutable_base_file)` getattr under one lock snapshot.
    pub fn getattr_with_cacheability(&self, ino: InodeId) -> Result<(InodeAttrs, bool), FsError> {
        let g = self.inner.read();
        let rec = g.inodes.get(&ino).ok_or(FsError::NotFound)?;
        let imm = Self::is_immutable_base_file_locked(&g, ino);
        Ok((rec.live_attrs(), imm))
    }

    pub fn getattr(&self, ino: InodeId) -> Result<InodeAttrs, FsError> {
        let g = self.inner.read();
        let rec = g.inodes.get(&ino).ok_or(FsError::NotFound)?;
        Ok(rec.live_attrs())
    }

    pub fn readlink(&self, ino: InodeId) -> Result<Vec<u8>, FsError> {
        let g = self.inner.read();
        let rec = g.inodes.get(&ino).ok_or(FsError::NotFound)?;
        match &rec.state {
            InodeState::Symlink { target, .. } => Ok(target.to_vec()),
            _ => Err(FsError::InvalidArg("not a symlink")),
        }
    }

    /// Metadata-only `chmod`/`utimens` does NOT copy file data; `size=Some(0)` uses O(1) truncate.
    pub fn setattr(
        &self,
        ino: InodeId,
        mode: Option<u32>,
        size: Option<u64>,
        mtime_ns: Option<i64>,
    ) -> Result<InodeAttrs, FsError> {
        if self.cfg.read_only {
            return Err(FsError::ReadOnly);
        }
        if let Some(new_size) = size {
            self.truncate_file_internal(ino, new_size)?;
        }
        let mut g = self.inner.write();
        let (unlinked, live_attrs) = {
            let rec = g.inodes.get_mut(&ino).ok_or(FsError::NotFound)?;
            if let Some(m) = mode {
                rec.state.attrs_mut().mode = m & 0o7777;
            }
            if let Some(mt) = mtime_ns {
                rec.state.attrs_mut().mtime_ns = mt;
            }
            if mode.is_some() || mtime_ns.is_some() {
                match &mut rec.state {
                    InodeState::File { meta_dirty, .. } | InodeState::Dir { meta_dirty, .. } => {
                        *meta_dirty = true;
                    }
                    InodeState::Symlink { .. } => {}
                }
            }
            (rec.unlinked, rec.live_attrs())
        };
        if (mode.is_some() || mtime_ns.is_some()) && !unlinked {
            g.active.dirty_inodes.insert(ino);
        }
        Ok(live_attrs)
    }

    /// Flush dirty file data (`datasync == true` -> `fdatasync`, `false` -> `fsync`) on live
    /// scratch or dirty chunk fds outside the mount lock. Immutable base files return `Ok(())`.
    pub fn fsync(&self, ino: InodeId, datasync: bool) -> Result<(), FsError> {
        let files_to_sync: Vec<Arc<File>> = {
            let g = self.inner.read();
            let rec = g.inodes.get(&ino).ok_or(FsError::NotFound)?;
            match &rec.state {
                InodeState::File { backing, .. } => match backing {
                    FileBacking::DirtyScratch { file, .. } => vec![Arc::clone(file)],
                    FileBacking::Chunked { dirty_chunks, .. } => {
                        dirty_chunks.values().map(|(f, _)| Arc::clone(f)).collect()
                    }
                    FileBacking::BaseInline { .. } | FileBacking::BaseBlob { .. } => Vec::new(),
                },
                InodeState::Dir { .. } | InodeState::Symlink { .. } => Vec::new(),
            }
        };

        for file in files_to_sync {
            if datasync {
                file.sync_data()?;
            } else {
                file.sync_all()?;
            }
        }
        Ok(())
    }

    pub fn read(&self, ino: InodeId, offset: u64, len: usize) -> Result<Vec<u8>, FsError> {
        if len == 0 {
            return Ok(Vec::new());
        }
        let backing = {
            let g = self.inner.read();
            let rec = g.inodes.get(&ino).ok_or(FsError::NotFound)?;
            match &rec.state {
                InodeState::File { backing, .. } => backing.clone(),
                InodeState::Dir { .. } => return Err(FsError::IsDir),
                InodeState::Symlink { .. } => return Err(FsError::InvalidArg("cannot read symlink")),
            }
        };

        match backing {
            FileBacking::BaseInline {
                shard,
                inline_off,
                size,
                ..
            } => {
                let sz = size as u64;
                if offset >= sz {
                    return Ok(Vec::new());
                }
                let raw = shard.as_bytes();
                let pool_off = u32::from_le_bytes(raw[24..28].try_into().unwrap()) as usize;
                let start = pool_off + inline_off as usize + offset as usize;
                let avail = (sz - offset) as usize;
                let take = avail.min(len);
                Ok(raw[start..start + take].to_vec())
            }
            FileBacking::BaseBlob { content_id, size } => {
                if offset >= size {
                    return Ok(Vec::new());
                }
                let cas_fd = self.cas.ensure_blob(content_id)?;
                let want = ((size - offset) as usize).min(len);
                let mut buf = vec![0u8; want];
                let n = read_full_at(cas_fd.file(), &mut buf, offset)?;
                buf.truncate(n);
                Ok(buf)
            }
            FileBacking::DirtyScratch { file, .. } => {
                let mut buf = vec![0u8; len];
                let n = read_full_at(&file, &mut buf, offset)?;
                buf.truncate(n);
                Ok(buf)
            }
            FileBacking::Chunked {
                base_extent,
                dirty_chunks,
                logical_size,
                base_valid_len,
            } => {
                if offset >= logical_size {
                    return Ok(Vec::new());
                }
                let want = ((logical_size - offset) as usize).min(len);
                let mut out = vec![0u8; want];
                let cs = base_extent.chunk_size() as u64;
                let mut done = 0usize;

                while done < want {
                    let cur_off = offset + done as u64;
                    let chunk_idx = (cur_off / cs) as usize;
                    let in_chunk_off = cur_off % cs;
                    let chunk_rem = (cs - in_chunk_off) as usize;
                    let take = chunk_rem.min(want - done);

                    if let Some((dirty_f, _)) = dirty_chunks.get(&(chunk_idx as u32)) {
                        let n = read_full_at(dirty_f, &mut out[done..done + take], in_chunk_off)?;
                        // Unwritten tail inside a sparse dirty chunk stays zeroed.
                        if n < take {
                            out[done + n..done + take].fill(0);
                        }
                    } else if chunk_idx < base_extent.chunk_count() {
                        let chunk_start = (chunk_idx as u64) * cs;
                        let valid_in_chunk = base_valid_len.saturating_sub(chunk_start).min(cs);
                        if in_chunk_off >= valid_in_chunk {
                            out[done..done + take].fill(0);
                        } else {
                            let readable = ((valid_in_chunk - in_chunk_off) as usize).min(take);
                            let cid = base_extent.chunk_id(chunk_idx);
                            if cid.is_zero() {
                                out[done..done + take].fill(0);
                            } else {
                                let cas_fd = self.cas.ensure_blob(cid)?;
                                let n = read_full_at(
                                    cas_fd.file(),
                                    &mut out[done..done + readable],
                                    in_chunk_off,
                                )?;
                                if n < take {
                                    out[done + n..done + take].fill(0);
                                }
                            }
                        }
                    } else {
                        out[done..done + take].fill(0);
                    }
                    done += take;
                }
                Ok(out)
            }
        }
    }

    pub fn write(&self, ino: InodeId, offset: u64, data: &[u8]) -> Result<usize, FsError> {
        if self.cfg.read_only {
            return Err(FsError::ReadOnly);
        }
        if data.is_empty() {
            return Ok(0);
        }
        let new_end = offset
            .checked_add(data.len() as u64)
            .ok_or(FsError::InvalidArg("write offset overflow"))?;

        let _io_guard = self.io_gate.read();
        let ino_lock = self.inode_io_lock(ino);
        let _ino_guard = ino_lock.lock();

        loop {
            match self.prepare_writable_file_locked(ino, true)? {
                WritableFilePrep::Chunked => {
                    let Some((base_extent, _)) =
                        self.reserve_chunked_dirty_locked(ino, new_end)?
                    else {
                        continue;
                    };
                    return self.write_chunked_locked(ino, &base_extent, offset, data, new_end);
                }
                WritableFilePrep::Scratch { file, generation } => {
                    write_full_at(&file, data, offset)?;
                    let now = InodeAttrs::now_ns();
                    {
                        let mut g = self.inner.write();
                        if let Some(rec) = g.inodes.get_mut(&ino) {
                            if let InodeState::File {
                                backing:
                                    FileBacking::DirtyScratch {
                                        generation: cur_gen,
                                        ..
                                    },
                                attrs,
                                ..
                            } = &mut rec.state
                            {
                                debug_assert_eq!(*cur_gen, generation);
                                if *cur_gen == generation {
                                    if new_end > attrs.size {
                                        attrs.size = new_end;
                                    }
                                    attrs.mtime_ns = now;
                                }
                            }
                            if !rec.unlinked {
                                g.active.dirty_inodes.insert(ino);
                            }
                        }
                    }
                    return Ok(data.len());
                }
            }
        }
    }

    fn reserve_chunked_dirty_locked(
        &self,
        ino: InodeId,
        required_size: u64,
    ) -> Result<Option<(Arc<merklefs_format::ValidatedExtent>, u32)>, FsError> {
        {
            let g = self.inner.read();
            let rec = g.inodes.get(&ino).ok_or(FsError::NotFound)?;
            match &rec.state {
                InodeState::File {
                    backing: FileBacking::Chunked { base_extent, .. },
                    ..
                } => {
                    let chunk_count =
                        validate_chunked_file_size(required_size, base_extent.chunk_size())?;
                    if rec.unlinked || g.active.dirty_inodes.contains(&ino) {
                        return Ok(Some((Arc::clone(base_extent), chunk_count)));
                    }
                }
                InodeState::File { .. } => return Ok(None),
                InodeState::Dir { .. } => return Err(FsError::IsDir),
                InodeState::Symlink { .. } => {
                    return Err(FsError::InvalidArg("cannot CoW symlink"))
                }
            }
        }

        let mut g = self.inner.write();
        let rec = g.inodes.get(&ino).ok_or(FsError::NotFound)?;
        let (base_extent, unlinked) = match &rec.state {
            InodeState::File {
                backing: FileBacking::Chunked { base_extent, .. },
                ..
            } => (Arc::clone(base_extent), rec.unlinked),
            InodeState::File { .. } => return Ok(None),
            InodeState::Dir { .. } => return Err(FsError::IsDir),
            InodeState::Symlink { .. } => return Err(FsError::InvalidArg("cannot CoW symlink")),
        };
        let chunk_count = validate_chunked_file_size(required_size, base_extent.chunk_size())?;
        if !unlinked {
            g.active.dirty_inodes.insert(ino);
            if let Some((parent, name)) = g.parent_of.get(&ino).cloned() {
                g.active
                    .entries
                    .entry((parent, name))
                    .or_insert(DeltaEntry::Present(ino));
            }
        }
        Ok(Some((base_extent, chunk_count)))
    }

    fn write_chunked_locked(
        &self,
        ino: InodeId,
        base_extent: &Arc<merklefs_format::ValidatedExtent>,
        offset: u64,
        data: &[u8],
        new_end: u64,
    ) -> Result<usize, FsError> {
        validate_chunked_file_size(new_end, base_extent.chunk_size())?;
        let cs = base_extent.chunk_size() as u64;
        let mut done = 0usize;
        while done < data.len() {
            let cur_off = offset + done as u64;
            let chunk_idx = u32::try_from(cur_off / cs).map_err(|_| FsError::FileTooLarge)?;
            if (chunk_idx as usize) >= MAX_EXTENT_CHUNKS {
                return Err(FsError::FileTooLarge);
            }
            let in_chunk_off = cur_off % cs;
            let take = ((cs - in_chunk_off) as usize).min(data.len() - done);

            let chunk_file = self.ensure_dirty_chunk_locked(ino, base_extent, chunk_idx)?;
            write_full_at(&chunk_file, &data[done..done + take], in_chunk_off)?;
            done += take;
        }

        let now = InodeAttrs::now_ns();
        {
            let mut g = self.inner.write();
            if let Some(rec) = g.inodes.get_mut(&ino) {
                if let InodeState::File {
                    backing:
                        FileBacking::Chunked {
                            base_extent: cur_extent,
                            logical_size,
                            ..
                        },
                    attrs,
                    ..
                } = &mut rec.state
                {
                    debug_assert!(Arc::ptr_eq(cur_extent, base_extent));
                    if Arc::ptr_eq(cur_extent, base_extent) {
                        if new_end > *logical_size {
                            *logical_size = new_end;
                        }
                        attrs.size = *logical_size;
                        attrs.mtime_ns = now;
                    }
                }
                if !rec.unlinked {
                    g.active.dirty_inodes.insert(ino);
                }
            }
        }
        Ok(data.len())
    }

    fn ensure_dirty_chunk_locked(
        &self,
        ino: InodeId,
        base_extent: &Arc<merklefs_format::ValidatedExtent>,
        chunk_idx: u32,
    ) -> Result<Arc<File>, FsError> {
        let base_valid_len = {
            let g = self.inner.read();
            let Some(rec) = g.inodes.get(&ino) else {
                return Err(FsError::NotFound);
            };
            if let InodeState::File {
                backing:
                    FileBacking::Chunked {
                        base_extent: cur_extent,
                        dirty_chunks,
                        base_valid_len,
                        ..
                    },
                ..
            } = &rec.state
            {
                if !Arc::ptr_eq(cur_extent, base_extent) {
                    return Err(FsError::Busy("chunked extent changed concurrently"));
                }
                if let Some((f, _)) = dirty_chunks.get(&chunk_idx) {
                    return Ok(Arc::clone(f));
                }
                *base_valid_len
            } else {
                return Err(FsError::InvalidArg("expected chunked file"));
            }
        };

        // Copy up only the valid (non-truncated) portion of this single chunk outside the mount lock!
        let cs = base_extent.chunk_size() as u64;
        let chunk_start = (chunk_idx as u64) * cs;
        let valid_base_bytes = base_valid_len.saturating_sub(chunk_start).min(cs);

        let (file, path) = if (chunk_idx as usize) < base_extent.chunk_count()
            && valid_base_bytes > 0
        {
            let cid = base_extent.chunk_id(chunk_idx as usize);
            let clen = (base_extent.chunk_len(chunk_idx as usize) as u64).min(valid_base_bytes);
            if cid.is_zero() {
                let (f, p, _) = self.scratch.create_empty("chunk", ino)?;
                (f, p)
            } else {
                let cas_fd = self.cas.ensure_blob(cid)?;
                let (f, p, _, reflinked) =
                    self.scratch
                        .clone_from_file("chunk", ino, cas_fd.file(), clen)?;
                // `FICLONE` clones the full source file regardless of `clen`; trim truncated tail.
                if clen < cas_fd.size() {
                    if let Err(e) = f.set_len(clen) {
                        drop(f);
                        self.scratch.remove_scratch_file(&p);
                        return Err(FsError::Io(e));
                    }
                }
                if reflinked {
                    self.cow_reflinks.fetch_add(1, Ordering::Relaxed);
                } else {
                    self.cow_copies.fetch_add(1, Ordering::Relaxed);
                }
                (f, p)
            }
        } else {
            let (f, p, _) = self.scratch.create_empty("chunk", ino)?;
            (f, p)
        };

        let mut g = self.inner.write();
        let Some(rec) = g.inodes.get_mut(&ino) else {
            self.scratch.remove_scratch_file(&path);
            return Err(FsError::NotFound);
        };
        let unlinked = rec.unlinked;
        if let InodeState::File {
            backing:
                FileBacking::Chunked {
                    base_extent: cur_extent,
                    dirty_chunks,
                    ..
                },
            ..
        } = &mut rec.state
        {
            if !Arc::ptr_eq(cur_extent, base_extent) {
                self.scratch.remove_scratch_file(&path);
                return Err(FsError::Busy("chunked extent changed concurrently"));
            }
            if let Some((existing, _)) = dirty_chunks.get(&chunk_idx) {
                self.scratch.remove_scratch_file(&path);
                return Ok(Arc::clone(existing));
            }
            dirty_chunks.insert(chunk_idx, (Arc::clone(&file), path));
        } else {
            self.scratch.remove_scratch_file(&path);
            return Err(FsError::InvalidArg("expected chunked file"));
        }
        if !unlinked {
            g.active.dirty_inodes.insert(ino);
        }
        Ok(file)
    }

    /// Upgrade a `BaseBlob` / `BaseInline` file to `DirtyScratch` in place (preserving `InodeId`!).
    /// Must only be called while holding `io_gate.read()` and `inode_io_lock(ino)`.
    /// When `reserve_active_dirty` is true, ensures `ino` is in `g.active.dirty_inodes` (unless
    /// unlinked) before returning `Scratch` so concurrent `advance_base` cannot promote/drop it.
    fn prepare_writable_file_locked(
        &self,
        ino: InodeId,
        reserve_active_dirty: bool,
    ) -> Result<WritableFilePrep, FsError> {
        enum Step {
            Ready(WritableFilePrep),
            MarkActiveDirty,
            Cow(FileBacking),
        }

        loop {
            let step = {
                let g = self.inner.read();
                let rec = g.inodes.get(&ino).ok_or(FsError::NotFound)?;
                match &rec.state {
                    InodeState::File {
                        backing:
                            FileBacking::DirtyScratch {
                                file, generation, ..
                            },
                        ..
                    } => {
                        if !reserve_active_dirty
                            || rec.unlinked
                            || g.active.dirty_inodes.contains(&ino)
                        {
                            Step::Ready(WritableFilePrep::Scratch {
                                file: Arc::clone(file),
                                generation: *generation,
                            })
                        } else {
                            Step::MarkActiveDirty
                        }
                    }
                    InodeState::File {
                        backing: FileBacking::Chunked { .. },
                        ..
                    } => Step::Ready(WritableFilePrep::Chunked),
                    InodeState::File { backing, .. } => Step::Cow(backing.clone()),
                    InodeState::Dir { .. } => return Err(FsError::IsDir),
                    InodeState::Symlink { .. } => {
                        return Err(FsError::InvalidArg("cannot CoW symlink"))
                    }
                }
            };

            match step {
                Step::Ready(prep) => return Ok(prep),
                Step::MarkActiveDirty => {
                    let mut g = self.inner.write();
                    let rec = g.inodes.get(&ino).ok_or(FsError::NotFound)?;
                    if let InodeState::File {
                        backing:
                            FileBacking::DirtyScratch {
                                file, generation, ..
                            },
                        ..
                    } = &rec.state
                    {
                        let file = Arc::clone(file);
                        let generation = *generation;
                        let unlinked = rec.unlinked;
                        if !unlinked {
                            g.active.dirty_inodes.insert(ino);
                            if let Some((parent, name)) = g.parent_of.get(&ino).cloned() {
                                g.active
                                    .entries
                                    .entry((parent, name))
                                    .or_insert(DeltaEntry::Present(ino));
                            }
                        }
                        return Ok(WritableFilePrep::Scratch { file, generation });
                    }
                    // Backing changed (e.g., `advance_base` promoted it); retry loop.
                }
                Step::Cow(backing) => {
                    // Perform CoW cloning outside the mount lock.
                    let (new_file, new_path, gen, expected_cid, expected_size) = match backing {
                        FileBacking::BaseBlob { content_id, size } => {
                            let cas_fd = self.cas.ensure_blob(content_id)?;
                            let (f, p, gen, reflinked) = self
                                .scratch
                                .clone_from_file("cow", ino, cas_fd.file(), size)?;
                            if reflinked {
                                self.cow_reflinks.fetch_add(1, Ordering::Relaxed);
                            } else {
                                self.cow_copies.fetch_add(1, Ordering::Relaxed);
                            }
                            (f, p, gen, content_id, size)
                        }
                        FileBacking::BaseInline {
                            shard,
                            inline_off,
                            size,
                            content_id,
                        } => {
                            let (f, p, gen) = self.scratch.create_empty("cow", ino)?;
                            let raw = shard.as_bytes();
                            let pool_off =
                                u32::from_le_bytes(raw[24..28].try_into().unwrap()) as usize;
                            let start = pool_off + inline_off as usize;
                            write_full_at(&f, &raw[start..start + size as usize], 0)?;
                            (f, p, gen, content_id, size as u64)
                        }
                        FileBacking::DirtyScratch { .. } | FileBacking::Chunked { .. } => continue,
                    };

                    let mut g = self.inner.write();
                    let Some(rec) = g.inodes.get_mut(&ino) else {
                        self.scratch.remove_scratch_file(&new_path);
                        return Err(FsError::NotFound);
                    };
                    let unlinked = rec.unlinked;
                    let matches_expected = matches!(
                        &rec.state,
                        InodeState::File {
                            backing: FileBacking::BaseBlob { content_id, size },
                            ..
                        } if *content_id == expected_cid && *size == expected_size
                    ) || matches!(
                        &rec.state,
                        InodeState::File {
                            backing: FileBacking::BaseInline { content_id, size, .. },
                            ..
                        } if *content_id == expected_cid && (*size as u64) == expected_size
                    );
                    if !matches_expected {
                        self.scratch.remove_scratch_file(&new_path);
                        continue;
                    }
                    if let InodeState::File { backing, .. } = &mut rec.state {
                        *backing = FileBacking::DirtyScratch {
                            file: Arc::clone(&new_file),
                            scratch_path: new_path,
                            generation: gen,
                        };
                    }
                    if !unlinked {
                        g.active.dirty_inodes.insert(ino);
                        if let Some((parent, name)) = g.parent_of.get(&ino).cloned() {
                            g.active
                                .entries
                                .entry((parent, name))
                                .or_insert(DeltaEntry::Present(ino));
                        }
                    }
                    return Ok(WritableFilePrep::Scratch {
                        file: new_file,
                        generation: gen,
                    });
                }
            }
        }
    }

    fn truncate_file_internal(&self, ino: InodeId, new_size: u64) -> Result<(), FsError> {
        let _io_guard = self.io_gate.read();
        let ino_lock = self.inode_io_lock(ino);
        let _ino_guard = ino_lock.lock();
        let now = InodeAttrs::now_ns();

        if new_size == 0 {
            // Fast path: if already DirtyScratch, reserve active dirty state and truncate in place
            // outside the mount lock without allocating a new scratch file.
            let existing_scratch = {
                let g = self.inner.read();
                let rec = g.inodes.get(&ino).ok_or(FsError::NotFound)?;
                match &rec.state {
                    InodeState::File {
                        backing:
                            FileBacking::DirtyScratch {
                                file, generation, ..
                            },
                        ..
                    } if rec.unlinked || g.active.dirty_inodes.contains(&ino) => {
                        Some((Arc::clone(file), *generation))
                    }
                    InodeState::File { .. } => None,
                    InodeState::Dir { .. } => return Err(FsError::IsDir),
                    InodeState::Symlink { .. } => {
                        return Err(FsError::InvalidArg("cannot truncate symlink"))
                    }
                }
            };

            let scratch_to_trunc = match existing_scratch {
                Some(pair) => Some(pair),
                None => {
                    let mut g = self.inner.write();
                    let rec = g.inodes.get(&ino).ok_or(FsError::NotFound)?;
                    match &rec.state {
                        InodeState::File {
                            backing:
                                FileBacking::DirtyScratch {
                                    file, generation, ..
                                },
                            ..
                        } => {
                            let pair = (Arc::clone(file), *generation);
                            if !rec.unlinked {
                                g.active.dirty_inodes.insert(ino);
                                if let Some((parent, name)) = g.parent_of.get(&ino).cloned() {
                                    g.active
                                        .entries
                                        .entry((parent, name))
                                        .or_insert(DeltaEntry::Present(ino));
                                }
                            }
                            Some(pair)
                        }
                        InodeState::File { .. } => None,
                        InodeState::Dir { .. } => return Err(FsError::IsDir),
                        InodeState::Symlink { .. } => {
                            return Err(FsError::InvalidArg("cannot truncate symlink"))
                        }
                    }
                }
            };

            if let Some((file, generation)) = scratch_to_trunc {
                file.set_len(0)?;
                let mut g = self.inner.write();
                if let Some(rec) = g.inodes.get_mut(&ino) {
                    if let InodeState::File {
                        backing:
                            FileBacking::DirtyScratch {
                                generation: cur_gen,
                                ..
                            },
                        attrs,
                        ..
                    } = &mut rec.state
                    {
                        debug_assert_eq!(*cur_gen, generation);
                        if *cur_gen == generation {
                            attrs.size = 0;
                            attrs.mtime_ns = now;
                        }
                    }
                    if !rec.unlinked {
                        g.active.dirty_inodes.insert(ino);
                    }
                }
                return Ok(());
            }

            // O(1) truncate(0): allocate an empty scratch file without cloning old bytes!
            let (f, p, gen) = self.scratch.create_empty("trunc", ino)?;
            let mut old_paths = Vec::new();
            {
                let mut g = self.inner.write();
                let Some(rec) = g.inodes.get_mut(&ino) else {
                    self.scratch.remove_scratch_file(&p);
                    return Err(FsError::NotFound);
                };
                let unlinked = rec.unlinked;
                match &mut rec.state {
                    InodeState::File { backing, attrs, .. } => {
                        let old = std::mem::replace(
                            backing,
                            FileBacking::DirtyScratch {
                                file: f,
                                scratch_path: p,
                                generation: gen,
                            },
                        );
                        match old {
                            FileBacking::DirtyScratch { scratch_path, .. } => {
                                old_paths.push(scratch_path);
                            }
                            FileBacking::Chunked { dirty_chunks, .. } => {
                                for (_, cp) in dirty_chunks.into_values() {
                                    old_paths.push(cp);
                                }
                            }
                            FileBacking::BaseBlob { .. } | FileBacking::BaseInline { .. } => {}
                        }
                        attrs.size = 0;
                        attrs.mtime_ns = now;
                    }
                    InodeState::Dir { .. } => {
                        self.scratch.remove_scratch_file(&p);
                        return Err(FsError::IsDir);
                    }
                    InodeState::Symlink { .. } => {
                        self.scratch.remove_scratch_file(&p);
                        return Err(FsError::InvalidArg("cannot truncate symlink"));
                    }
                }
                if !unlinked {
                    g.active.dirty_inodes.insert(ino);
                    if let Some((parent, name)) = g.parent_of.get(&ino).cloned() {
                        g.active
                            .entries
                            .entry((parent, name))
                            .or_insert(DeltaEntry::Present(ino));
                    }
                }
            }
            for op in old_paths {
                self.scratch.remove_scratch_file(&op);
            }
            return Ok(());
        }

        // Non-zero truncate: handle chunked vs regular file.
        loop {
            match self.prepare_writable_file_locked(ino, true)? {
                WritableFilePrep::Chunked => {
                    let Some((base_extent, keep_chunks)) =
                        self.reserve_chunked_dirty_locked(ino, new_size)?
                    else {
                        continue;
                    };
                    let cs = base_extent.chunk_size() as u64;
                    let last_idx = keep_chunks - 1;
                    let tail_len = new_size - (last_idx as u64) * cs;

                    let tail_chunk_to_shrink: Option<Arc<File>> = {
                        let g = self.inner.read();
                        match g.inodes.get(&ino).map(|r| &r.state) {
                            Some(InodeState::File {
                                backing:
                                    FileBacking::Chunked {
                                        dirty_chunks,
                                        logical_size,
                                        ..
                                    },
                                ..
                            }) if new_size < *logical_size && tail_len < cs => {
                                dirty_chunks.get(&last_idx).map(|(f, _)| Arc::clone(f))
                            }
                            _ => None,
                        }
                    };
                    if let Some(cf) = tail_chunk_to_shrink {
                        if cf.metadata()?.len() > tail_len {
                            cf.set_len(tail_len)?;
                        }
                    }

                    let mut removed_paths = Vec::new();
                    {
                        let mut g = self.inner.write();
                        let rec = g.inodes.get_mut(&ino).ok_or(FsError::NotFound)?;
                        let unlinked = rec.unlinked;
                        if let InodeState::File {
                            backing:
                                FileBacking::Chunked {
                                    dirty_chunks,
                                    logical_size,
                                    base_valid_len,
                                    ..
                                },
                            attrs,
                            ..
                        } = &mut rec.state
                        {
                            dirty_chunks.retain(|&idx, (_, p)| {
                                if idx < keep_chunks {
                                    true
                                } else {
                                    removed_paths.push(p.clone());
                                    false
                                }
                            });
                            if new_size < *base_valid_len {
                                *base_valid_len = new_size;
                            }
                            *logical_size = new_size;
                            attrs.size = new_size;
                            attrs.mtime_ns = now;
                        }
                        if !unlinked {
                            g.active.dirty_inodes.insert(ino);
                        }
                    }
                    for op in removed_paths {
                        self.scratch.remove_scratch_file(&op);
                    }
                    return Ok(());
                }
                WritableFilePrep::Scratch { file, generation } => {
                    file.set_len(new_size)?;
                    let mut g = self.inner.write();
                    if let Some(rec) = g.inodes.get_mut(&ino) {
                        if let InodeState::File {
                            backing:
                                FileBacking::DirtyScratch {
                                    generation: cur_gen,
                                    ..
                                },
                            attrs,
                            ..
                        } = &mut rec.state
                        {
                            debug_assert_eq!(*cur_gen, generation);
                            if *cur_gen == generation {
                                attrs.size = new_size;
                                attrs.mtime_ns = now;
                            }
                        }
                        if !rec.unlinked {
                            g.active.dirty_inodes.insert(ino);
                        }
                    }
                    return Ok(());
                }
            }
        }
    }

    pub fn create(
        &self,
        parent_ino: InodeId,
        name: &[u8],
        mode: u32,
    ) -> Result<(InodeId, InodeAttrs), FsError> {
        if self.cfg.read_only {
            return Err(FsError::ReadOnly);
        }
        validate_entry_name(name).map_err(|_| FsError::InvalidArg("invalid filename"))?;

        let mut prepared_scratch: Option<(InodeId, Arc<File>, PathBuf, u64)> = None;
        let cleanup_scratch =
            |prep: &mut Option<(InodeId, Arc<File>, PathBuf, u64)>| {
                if let Some((_, _, p, _)) = prep.take() {
                    self.scratch.remove_scratch_file(&p);
                }
            };

        loop {
            let checked_base_shard = match self.lookup_for_mutation(parent_ino, name) {
                Ok(LookupResolution::Found { .. }) => {
                    cleanup_scratch(&mut prepared_scratch);
                    return Err(FsError::AlreadyExists);
                }
                Ok(LookupResolution::Absent { checked_base_shard }) => checked_base_shard,
                Err(e) => {
                    cleanup_scratch(&mut prepared_scratch);
                    return Err(e);
                }
            };

            if prepared_scratch.is_none() {
                let ino = {
                    let mut g = self.inner.write();
                    match g.inodes.get(&parent_ino) {
                        Some(rec) if !rec.unlinked && rec.state.kind() == EntryKind::Dir => {}
                        Some(rec) if !rec.unlinked => return Err(FsError::NotDir),
                        _ => return Err(FsError::NotFound),
                    }
                    g.alloc_synthetic_ino()
                };
                let (file, path, gen) = self.scratch.create_empty("new", ino)?;
                prepared_scratch = Some((ino, file, path, gen));
            }

            let mut g = self.inner.write();
            match g.resolve_live_in_memory(parent_ino, name) {
                Ok(Ok(Some(_))) => {
                    drop(g);
                    cleanup_scratch(&mut prepared_scratch);
                    return Err(FsError::AlreadyExists);
                }
                Ok(Ok(None)) => {}
                Ok(Err(cur_sid)) if checked_base_shard == Some(cur_sid) => {}
                Ok(Err(_)) => continue,
                Err(e) => {
                    drop(g);
                    cleanup_scratch(&mut prepared_scratch);
                    return Err(e);
                }
            }

            let now = InodeAttrs::now_ns();
            let (ino, file, path, gen) = prepared_scratch.take().expect("prepared above");
            let attrs = InodeAttrs::file(mode, 0, now);
            g.inodes.insert(
                ino,
                InodeRecord::new(
                    ino,
                    InodeState::File {
                        backing: FileBacking::DirtyScratch {
                            file,
                            scratch_path: path,
                            generation: gen,
                        },
                        attrs,
                        meta_dirty: false,
                    },
                ),
            );
            g.active
                .entries
                .insert((parent_ino, name.to_vec()), DeltaEntry::Present(ino));
            g.active.dirty_inodes.insert(ino);
            g.dentries.insert((parent_ino, name.to_vec()), ino);
            g.parent_of.insert(ino, (parent_ino, name.to_vec()));
            g.bump_dir_mtime(parent_ino);
            return Ok((ino, attrs));
        }
    }

    pub fn mkdir(
        &self,
        parent_ino: InodeId,
        name: &[u8],
        mode: u32,
    ) -> Result<(InodeId, InodeAttrs), FsError> {
        if self.cfg.read_only {
            return Err(FsError::ReadOnly);
        }
        validate_entry_name(name).map_err(|_| FsError::InvalidArg("invalid dirname"))?;

        loop {
            let checked_base_shard = match self.lookup_for_mutation(parent_ino, name)? {
                LookupResolution::Found { .. } => return Err(FsError::AlreadyExists),
                LookupResolution::Absent { checked_base_shard } => checked_base_shard,
            };

            let mut g = self.inner.write();
            match g.resolve_live_in_memory(parent_ino, name)? {
                Ok(Some(_)) => return Err(FsError::AlreadyExists),
                Ok(None) => {}
                Err(cur_sid) if checked_base_shard == Some(cur_sid) => {}
                Err(_) => continue,
            }

            let now = InodeAttrs::now_ns();
            let ino = g.alloc_synthetic_ino();
            let attrs = InodeAttrs::dir(mode, now);
            g.inodes.insert(
                ino,
                InodeRecord::new(
                    ino,
                    InodeState::Dir {
                        base_shard: None,
                        attrs,
                        meta_dirty: false,
                    },
                ),
            );
            // Mark newly created dir opaque so lower-layer entries can never leak into it.
            g.active.opaque_dirs.insert(ino);
            g.active
                .entries
                .insert((parent_ino, name.to_vec()), DeltaEntry::Present(ino));
            g.active.dirty_inodes.insert(ino);
            g.dentries.insert((parent_ino, name.to_vec()), ino);
            g.parent_of.insert(ino, (parent_ino, name.to_vec()));
            g.bump_dir_mtime(parent_ino);
            return Ok((ino, attrs));
        }
    }

    pub fn symlink(
        &self,
        parent_ino: InodeId,
        name: &[u8],
        target: &[u8],
    ) -> Result<(InodeId, InodeAttrs), FsError> {
        if self.cfg.read_only {
            return Err(FsError::ReadOnly);
        }
        validate_entry_name(name).map_err(|_| FsError::InvalidArg("invalid symlink name"))?;
        if target.is_empty() || target.len() > merklefs_format::INLINE_MAX_BYTES {
            return Err(FsError::InvalidArg("invalid symlink target length"));
        }

        loop {
            let checked_base_shard = match self.lookup_for_mutation(parent_ino, name)? {
                LookupResolution::Found { .. } => return Err(FsError::AlreadyExists),
                LookupResolution::Absent { checked_base_shard } => checked_base_shard,
            };

            let mut g = self.inner.write();
            match g.resolve_live_in_memory(parent_ino, name)? {
                Ok(Some(_)) => return Err(FsError::AlreadyExists),
                Ok(None) => {}
                Err(cur_sid) if checked_base_shard == Some(cur_sid) => {}
                Err(_) => continue,
            }

            let now = InodeAttrs::now_ns();
            let ino = g.alloc_synthetic_ino();
            let attrs = InodeAttrs::symlink(target.len() as u64, now);
            g.inodes.insert(
                ino,
                InodeRecord::new(
                    ino,
                    InodeState::Symlink {
                        target: Arc::from(target),
                        attrs,
                    },
                ),
            );
            g.active
                .entries
                .insert((parent_ino, name.to_vec()), DeltaEntry::Present(ino));
            g.active.dirty_inodes.insert(ino);
            g.dentries.insert((parent_ino, name.to_vec()), ino);
            g.parent_of.insert(ino, (parent_ino, name.to_vec()));
            g.bump_dir_mtime(parent_ino);
            return Ok((ino, attrs));
        }
    }

    /// Resolve `(parent_ino, name)` for mutation operations without holding `inner.write()`
    /// across CAS shard faults. Instantiates the target inode if found in `base_shard`, or
    /// records the immutable `base_shard` that confirmed its absence.
    fn lookup_for_mutation(
        &self,
        parent_ino: InodeId,
        name: &[u8],
    ) -> Result<LookupResolution, FsError> {
        loop {
            let base_shard = {
                let g = self.inner.read();
                match g.resolve_live_in_memory(parent_ino, name)? {
                    Ok(Some(ino)) => {
                        let rec = g.inodes.get(&ino).ok_or(FsError::NotFound)?;
                        return Ok(LookupResolution::Found {
                            ino,
                            kind: rec.state.kind(),
                        });
                    }
                    Ok(None) => {
                        return Ok(LookupResolution::Absent {
                            checked_base_shard: None,
                        });
                    }
                    Err(sid) => sid,
                }
            };

            if lookup_prolly_dir(base_shard, name, self.cas.as_ref())?.is_none() {
                return Ok(LookupResolution::Absent {
                    checked_base_shard: Some(base_shard),
                });
            }

            match self.lookup(parent_ino, name) {
                Ok((ino, attrs)) => {
                    return Ok(LookupResolution::Found {
                        ino,
                        kind: attrs.kind,
                    });
                }
                Err(FsError::NotFound) => continue,
                Err(e) => return Err(e),
            }
        }
    }

    /// Check whether `dir_ino` is empty without holding `inner.write()` across CAS shard scans,
    /// returning a validation token (`(base_epoch, dir_gen, frozen_gen)`) that must still match
    /// under `inner.write()` before committing `rmdir` or directory-replacing `rename`.
    fn check_dir_empty_for_mutation(&self, dir_ino: InodeId) -> Result<DirEmptyCheck, FsError> {
        let (base_shard, whiteouts, token) = {
            let g = self.inner.read();
            let rec = g.inodes.get(&dir_ino).ok_or(FsError::NotFound)?;
            if rec.unlinked {
                return Err(FsError::NotFound);
            }
            let InodeState::Dir { base_shard, .. } = &rec.state else {
                return Err(FsError::NotDir);
            };
            let token = g.dir_state_token(dir_ino);
            let active_opaque = g.active.opaque_dirs.contains(&dir_ino);
            let mut active_whiteouts: HashSet<Vec<u8>> = HashSet::new();

            for ((p, name), ent) in &g.active.entries {
                if *p != dir_ino {
                    continue;
                }
                match ent {
                    DeltaEntry::Whiteout => {
                        active_whiteouts.insert(name.clone());
                    }
                    DeltaEntry::Present(_) | DeltaEntry::SubtreeBind { .. } => {
                        return Ok(DirEmptyCheck::NotEmpty);
                    }
                }
            }
            if active_opaque {
                return Ok(DirEmptyCheck::Empty { token });
            }

            let mut all_whiteouts = active_whiteouts;
            if let Some(ref frozen) = g.frozen {
                for ((p, name), ent) in &frozen.entries {
                    if *p != dir_ino || all_whiteouts.contains(name) {
                        continue;
                    }
                    match ent {
                        DeltaEntry::Whiteout => {
                            all_whiteouts.insert(name.clone());
                        }
                        DeltaEntry::Present(_) | DeltaEntry::SubtreeBind { .. } => {
                            return Ok(DirEmptyCheck::NotEmpty);
                        }
                    }
                }
                if frozen.opaque_dirs.contains(&dir_ino) {
                    return Ok(DirEmptyCheck::Empty { token });
                }
            }

            match *base_shard {
                None => return Ok(DirEmptyCheck::Empty { token }),
                Some(sid) => (sid, all_whiteouts, token),
            }
        };

        let mut cursor = ProllyCursor::new(base_shard, self.cas.as_ref())?;
        while let Some((leaf, idx)) = cursor.next_entry(self.cas.as_ref())? {
            let e = leaf.entry(idx);
            if !whiteouts.contains(e.name) {
                return Ok(DirEmptyCheck::NotEmpty);
            }
        }
        Ok(DirEmptyCheck::Empty { token })
    }

    pub fn unlink(&self, parent_ino: InodeId, name: &[u8]) -> Result<(), FsError> {
        if self.cfg.read_only {
            return Err(FsError::ReadOnly);
        }
        validate_entry_name(name).map_err(|_| FsError::InvalidArg("invalid filename"))?;

        loop {
            let (target_ino, attrs) = self.lookup(parent_ino, name)?;
            if attrs.kind == EntryKind::Dir {
                return Err(FsError::IsDir);
            }

            let mut scratch_to_remove = Vec::new();
            {
                let mut g = self.inner.write();
                match g.resolve_live_in_memory(parent_ino, name)? {
                    Ok(Some(live_ino)) if live_ino == target_ino => {
                        let kind = match g.inodes.get(&live_ino) {
                            Some(rec) if !rec.unlinked => rec.state.kind(),
                            _ => return Err(FsError::NotFound),
                        };
                        if kind == EntryKind::Dir {
                            return Err(FsError::IsDir);
                        }
                        g.active
                            .entries
                            .insert((parent_ino, name.to_vec()), DeltaEntry::Whiteout);
                        g.dentries.remove(&(parent_ino, name.to_vec()));
                        if g.parent_of
                            .get(&live_ino)
                            .is_some_and(|(p, n)| *p == parent_ino && n.as_slice() == name)
                        {
                            g.parent_of.remove(&live_ino);
                        }
                        g.active.dirty_inodes.remove(&live_ino);
                        if let Some(rec) = g.inodes.get_mut(&live_ino) {
                            rec.unlinked = true;
                            if rec.nlookup == 0 && rec.open_handles == 0 {
                                if let Some(removed) = g.inodes.remove(&live_ino) {
                                    collect_scratch_paths(&removed.state, &mut scratch_to_remove);
                                }
                            }
                        }
                        g.bump_dir_mtime(parent_ino);
                    }
                    Ok(None) => return Err(FsError::NotFound),
                    Ok(Some(_)) | Err(_) => continue,
                }
            }
            for p in scratch_to_remove {
                self.scratch.remove_scratch_file(&p);
            }
            return Ok(());
        }
    }

    pub fn rmdir(&self, parent_ino: InodeId, name: &[u8]) -> Result<(), FsError> {
        if self.cfg.read_only {
            return Err(FsError::ReadOnly);
        }
        validate_entry_name(name).map_err(|_| FsError::InvalidArg("invalid dirname"))?;

        loop {
            let (target_ino, attrs) = self.lookup(parent_ino, name)?;
            if attrs.kind != EntryKind::Dir {
                return Err(FsError::NotDir);
            }
            let empty_token = match self.check_dir_empty_for_mutation(target_ino) {
                Ok(DirEmptyCheck::Empty { token }) => token,
                Ok(DirEmptyCheck::NotEmpty) => return Err(FsError::NotEmpty),
                Err(FsError::NotFound) => continue,
                Err(e) => return Err(e),
            };

            let mut g = self.inner.write();
            match g.resolve_live_in_memory(parent_ino, name)? {
                Ok(Some(live_ino)) if live_ino == target_ino => {
                    if live_ino == ROOT_INO {
                        return Err(FsError::Busy("cannot remove root directory"));
                    }
                    let kind = match g.inodes.get(&live_ino) {
                        Some(rec) if !rec.unlinked => rec.state.kind(),
                        _ => return Err(FsError::NotFound),
                    };
                    if kind != EntryKind::Dir {
                        return Err(FsError::NotDir);
                    }
                    if g.dir_state_token(live_ino) != empty_token {
                        continue;
                    }
                    g.active
                        .entries
                        .insert((parent_ino, name.to_vec()), DeltaEntry::Whiteout);
                    g.dentries.remove(&(parent_ino, name.to_vec()));
                    if g.parent_of
                        .get(&live_ino)
                        .is_some_and(|(p, n)| *p == parent_ino && n.as_slice() == name)
                    {
                        g.parent_of.remove(&live_ino);
                    }
                    g.active.dirty_inodes.remove(&live_ino);
                    if let Some(rec) = g.inodes.get_mut(&live_ino) {
                        rec.unlinked = true;
                        if rec.nlookup == 0 && rec.open_handles == 0 {
                            g.inodes.remove(&live_ino);
                            g.dir_gens.remove(&live_ino);
                        }
                    }
                    g.bump_dir_mtime(parent_ino);
                    return Ok(());
                }
                Ok(None) => return Err(FsError::NotFound),
                Ok(Some(_)) | Err(_) => continue,
            }
        }
    }

    /// O(1) directory & file rename with full cycle detection and POSIX replacement checks.
    pub fn rename(
        &self,
        old_parent: InodeId,
        old_name: &[u8],
        new_parent: InodeId,
        new_name: &[u8],
    ) -> Result<(), FsError> {
        if self.cfg.read_only {
            return Err(FsError::ReadOnly);
        }
        validate_entry_name(old_name).map_err(|_| FsError::InvalidArg("invalid old_name"))?;
        validate_entry_name(new_name).map_err(|_| FsError::InvalidArg("invalid new_name"))?;

        loop {
            let (src_ino, src_attrs) = self.lookup(old_parent, old_name)?;
            if old_parent == new_parent && old_name == new_name {
                return Ok(());
            }

            let dst_res = self.lookup_for_mutation(new_parent, new_name)?;
            let mut dst_empty_token: Option<(u64, u64, Option<u64>)> = None;
            if let LookupResolution::Found {
                ino: dst_ino,
                kind: dst_kind,
            } = dst_res
            {
                if dst_ino == src_ino {
                    // Revalidate same-inode identity under write lock before returning.
                } else {
                    if src_attrs.kind == EntryKind::Dir && dst_kind != EntryKind::Dir {
                        return Err(FsError::NotDir);
                    }
                    if src_attrs.kind != EntryKind::Dir && dst_kind == EntryKind::Dir {
                        return Err(FsError::IsDir);
                    }
                    if dst_kind == EntryKind::Dir {
                        match self.check_dir_empty_for_mutation(dst_ino) {
                            Ok(DirEmptyCheck::Empty { token }) => {
                                dst_empty_token = Some(token);
                            }
                            Ok(DirEmptyCheck::NotEmpty) => return Err(FsError::NotEmpty),
                            Err(FsError::NotFound) => continue,
                            Err(e) => return Err(e),
                        }
                    }
                }
            }

            let mut scratch_to_remove = Vec::new();
            {
                let mut g = self.inner.write();

                // 1. Revalidate live source under write lock.
                let live_src = match g.resolve_live_in_memory(old_parent, old_name)? {
                    Ok(Some(ino)) if ino == src_ino => ino,
                    Ok(None) => return Err(FsError::NotFound),
                    Ok(Some(_)) | Err(_) => continue,
                };
                if live_src == ROOT_INO {
                    return Err(FsError::Busy("cannot rename root directory"));
                }
                let live_src_kind = match g.inodes.get(&live_src) {
                    Some(rec) if !rec.unlinked => rec.state.kind(),
                    _ => return Err(FsError::NotFound),
                };
                if live_src_kind != src_attrs.kind {
                    continue;
                }

                // 2. Revalidate live destination under write lock.
                let live_dst = match dst_res {
                    LookupResolution::Found {
                        ino: expected_dst,
                        kind: expected_dst_kind,
                    } => match g.resolve_live_in_memory(new_parent, new_name)? {
                        Ok(Some(ino)) if ino == expected_dst => {
                            let kind = match g.inodes.get(&ino) {
                                Some(rec) if !rec.unlinked => rec.state.kind(),
                                _ => continue,
                            };
                            if kind != expected_dst_kind {
                                continue;
                            }
                            if ino == live_src {
                                return Ok(());
                            }
                            if live_src_kind == EntryKind::Dir && kind != EntryKind::Dir {
                                return Err(FsError::NotDir);
                            }
                            if live_src_kind != EntryKind::Dir && kind == EntryKind::Dir {
                                return Err(FsError::IsDir);
                            }
                            if kind == EntryKind::Dir {
                                let Some(token) = dst_empty_token else {
                                    continue;
                                };
                                if g.dir_state_token(ino) != token {
                                    continue;
                                }
                            }
                            Some(ino)
                        }
                        _ => continue,
                    },
                    LookupResolution::Absent { checked_base_shard } => {
                        match g.resolve_live_in_memory(new_parent, new_name)? {
                            Ok(None) => None,
                            Err(cur_sid) if checked_base_shard == Some(cur_sid) => None,
                            _ => continue,
                        }
                    }
                };

                // 3. Verify BOTH old_parent and new_parent reach ROOT_INO via live bindings
                //    (preventing renames out of a detached swap_subtree) and reject cycles.
                g.check_dir_reachable_from_root(old_parent, None)?;
                g.check_dir_reachable_from_root(
                    new_parent,
                    (live_src_kind == EntryKind::Dir).then_some(live_src),
                )?;

                // 4. Commit atomically.
                if let Some(dst_ino) = live_dst {
                    if g.parent_of
                        .get(&dst_ino)
                        .is_some_and(|(p, n)| *p == new_parent && n.as_slice() == new_name)
                    {
                        g.parent_of.remove(&dst_ino);
                    }
                    g.active.dirty_inodes.remove(&dst_ino);
                    if let Some(rec) = g.inodes.get_mut(&dst_ino) {
                        rec.unlinked = true;
                        if rec.nlookup == 0 && rec.open_handles == 0 {
                            if let Some(removed) = g.inodes.remove(&dst_ino) {
                                collect_scratch_paths(&removed.state, &mut scratch_to_remove);
                                g.dir_gens.remove(&dst_ino);
                            }
                        }
                    }
                }

                g.active
                    .entries
                    .insert((old_parent, old_name.to_vec()), DeltaEntry::Whiteout);
                g.dentries.remove(&(old_parent, old_name.to_vec()));

                let new_entry = match g.inodes.get(&live_src).map(|r| &r.state) {
                    Some(InodeState::Dir {
                        base_shard: Some(sid),
                        ..
                    }) => DeltaEntry::SubtreeBind {
                        ino: live_src,
                        shard_id: *sid,
                    },
                    _ => DeltaEntry::Present(live_src),
                };
                g.active
                    .entries
                    .insert((new_parent, new_name.to_vec()), new_entry);
                g.dentries.insert((new_parent, new_name.to_vec()), live_src);
                g.parent_of
                    .insert(live_src, (new_parent, new_name.to_vec()));
                g.active.dirty_inodes.insert(live_src);
                g.bump_dir_mtime(old_parent);
                if new_parent != old_parent {
                    g.bump_dir_mtime(new_parent);
                }
            }
            for p in scratch_to_remove {
                self.scratch.remove_scratch_file(&p);
            }
            return Ok(());
        }
    }

    /// Pin a merged, mutation-stable `DirHandle` for `dir_ino` with `.` (1) and `..` (2).
    pub fn opendir(&self, dir_ino: InodeId) -> Result<DirHandle, FsError> {
        let (parent_ino, base_shard, dir_token, frozen_opt, active_opaque, active_entries, frozen_opaque) = {
            let g = self.inner.read();
            let rec = g.inodes.get(&dir_ino).ok_or(FsError::NotFound)?;
            let InodeState::Dir { base_shard, .. } = &rec.state else {
                return Err(FsError::NotDir);
            };
            let parent_ino = g.parent_of.get(&dir_ino).map(|(p, _)| *p).unwrap_or(ROOT_INO);
            let dir_token = g.dir_state_token(dir_ino);
            let active_opaque = g.active.opaque_dirs.contains(&dir_ino);
            let active_entries: Vec<(Vec<u8>, DeltaEntry)> = g
                .active
                .entries
                .iter()
                .filter(|((p, _), _)| *p == dir_ino)
                .map(|((_, n), e)| (n.clone(), e.clone()))
                .collect();
            let frozen_opt = g.frozen.clone();
            let frozen_opaque = frozen_opt
                .as_ref()
                .is_some_and(|f| f.opaque_dirs.contains(&dir_ino));
            (
                parent_ino,
                *base_shard,
                dir_token,
                frozen_opt,
                active_opaque,
                active_entries,
                frozen_opaque,
            )
        };

        let mut merged: BTreeMap<Vec<u8>, (InodeId, EntryKind)> = BTreeMap::new();

        // 1. Base shard entries (unless opaque in active or frozen).
        // Never mutate `g.dentries` from a scan: a stale scan could otherwise inject an obsolete
        // `(dir_ino, old_name) -> renamed_ino` alias after a concurrent rename + snapshot.
        if !active_opaque && !frozen_opaque {
            if let Some(sid) = base_shard {
                let mut cursor = ProllyCursor::new(sid, self.cas.as_ref())?;
                while let Some((leaf, idx)) = cursor.next_entry(self.cas.as_ref())? {
                    let e = leaf.entry(idx);
                    let ino = {
                        let mut g = self.inner.write();
                        if g.dir_state_token(dir_ino) == dir_token {
                            if let Some(existing) = g.dentry_live_ino(dir_ino, e.name) {
                                existing
                            } else {
                                g.deterministic_base_ino(dir_ino, leaf.id(), idx)
                            }
                        } else {
                            g.deterministic_base_ino(dir_ino, leaf.id(), idx)
                        }
                    };
                    merged.insert(e.name.to_vec(), (ino, e.kind));
                }
            }
        }

        // 2. Frozen overlay (unless opaque in active).
        if !active_opaque {
            if let Some(ref frozen) = frozen_opt {
                for ((p, name), ent) in &frozen.entries {
                    if *p != dir_ino {
                        continue;
                    }
                    match ent {
                        DeltaEntry::Whiteout => {
                            merged.remove(name);
                        }
                        DeltaEntry::Present(ino) | DeltaEntry::SubtreeBind { ino, .. } => {
                            let kind = frozen
                                .frozen_inodes
                                .get(ino)
                                .map(frozen_inode_kind)
                                .unwrap_or(EntryKind::File);
                            merged.insert(name.clone(), (*ino, kind));
                        }
                    }
                }
            }
        }

        // 3. Active overlay.
        {
            let g = self.inner.read();
            for (name, ent) in active_entries {
                match ent {
                    DeltaEntry::Whiteout => {
                        merged.remove(&name);
                    }
                    DeltaEntry::Present(ino) | DeltaEntry::SubtreeBind { ino, .. } => {
                        let kind = g
                            .inodes
                            .get(&ino)
                            .map(|r| r.state.kind())
                            .unwrap_or(EntryKind::File);
                        merged.insert(name, (ino, kind));
                    }
                }
            }
        }

        let mut entries = Vec::with_capacity(merged.len() + 2);
        entries.push(DirEntryView {
            ino: dir_ino,
            cookie: 1,
            kind: EntryKind::Dir,
            name: b".".to_vec(),
        });
        entries.push(DirEntryView {
            ino: parent_ino,
            cookie: 2,
            kind: EntryKind::Dir,
            name: b"..".to_vec(),
        });
        for (i, (name, (ino, kind))) in merged.into_iter().enumerate() {
            entries.push(DirEntryView {
                ino,
                cookie: (i as u64) + 3,
                kind,
                name,
            });
        }
        Ok(DirHandle { entries })
    }

    /// Phase 1 of `SNAPSHOT`: Seal `active` into an immutable `FrozenLayer` via private
    /// `FICLONE` scratch clones (NO `fsync` under lock!), and immediately install an empty `active`.
    pub fn seal_snapshot(&self) -> Result<Arc<FrozenLayer>, FsError> {
        struct PartialFrozenInodes(HashMap<InodeId, FrozenInode>);
        impl Drop for PartialFrozenInodes {
            fn drop(&mut self) {
                for fi in self.0.values() {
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

        // Quiesce in-flight `write`/`write_chunked`/`truncate` calls so clones never capture
        // half-done writes or mismatched `attrs.size`.
        let _io_guard = self.io_gate.write();
        let mut g = self.inner.write();
        if g.frozen.is_some() {
            return Err(FsError::Busy("a snapshot is already in progress on this mount"));
        }

        let base_epoch = g.base_epoch;
        let frozen_gen = g.next_frozen_gen;
        g.next_frozen_gen += 1;
        let base_root = g.base_root;

        // Collect all inodes referenced by `active` (entries, dirty_inodes, and their ancestors).
        let mut needed_inodes: HashSet<InodeId> = HashSet::new();
        needed_inodes.insert(ROOT_INO);
        for (&(parent, _), ent) in &g.active.entries {
            needed_inodes.insert(parent);
            match ent {
                DeltaEntry::Present(ino) | DeltaEntry::SubtreeBind { ino, .. } => {
                    needed_inodes.insert(*ino);
                }
                DeltaEntry::Whiteout => {}
            }
        }
        for &ino in &g.active.dirty_inodes {
            needed_inodes.insert(ino);
        }
        // Walk all needed inodes up to ROOT_INO so ancestor Dir records are captured too.
        let initial: Vec<InodeId> = needed_inodes.iter().copied().collect();
        for start in initial {
            let mut cur = start;
            while cur != ROOT_INO {
                if let Some(&(parent, _)) = g.parent_of.get(&cur) {
                    needed_inodes.insert(parent);
                    cur = parent;
                } else {
                    break;
                }
            }
        }

        let mut partial_frozen = PartialFrozenInodes(HashMap::new());
        let mut unlinked_set: HashSet<InodeId> = HashSet::new();
        for ino in needed_inodes {
            let Some(rec) = g.inodes.get(&ino) else {
                continue;
            };
            if rec.unlinked {
                unlinked_set.insert(ino);
                continue;
            }
            let live_attrs = rec.live_attrs();
            let fi = match &rec.state {
                InodeState::Dir { base_shard, .. } => FrozenInode::Dir {
                    base_shard: *base_shard,
                    attrs: live_attrs,
                },
                InodeState::Symlink { target, .. } => FrozenInode::Symlink {
                    target: Arc::clone(target),
                    attrs: live_attrs,
                },
                InodeState::File { backing, .. } => match backing {
                    FileBacking::BaseBlob { content_id, .. } => FrozenInode::FileBaseBlob {
                        content_id: *content_id,
                        attrs: live_attrs,
                    },
                    FileBacking::BaseInline {
                        shard,
                        inline_off,
                        size,
                        content_id,
                    } => FrozenInode::FileBaseInline {
                        shard: Arc::clone(shard),
                        inline_off: *inline_off,
                        size: *size,
                        content_id: *content_id,
                        attrs: live_attrs,
                    },
                    FileBacking::DirtyScratch { file, .. } => {
                        let len = file.metadata()?.len();
                        let (clone_file, clone_path, _, reflinked) =
                            self.scratch.clone_from_file("snap", ino, file, len)?;
                        if reflinked {
                            self.cow_reflinks.fetch_add(1, Ordering::Relaxed);
                        } else {
                            self.cow_copies.fetch_add(1, Ordering::Relaxed);
                        }
                        FrozenInode::FileScratch {
                            clone_file,
                            clone_path,
                            attrs: live_attrs,
                        }
                    }
                    FileBacking::Chunked {
                        base_extent,
                        dirty_chunks,
                        logical_size,
                        base_valid_len,
                    } => {
                        struct PartialChunkClones(HashMap<u32, (Arc<File>, PathBuf)>);
                        impl Drop for PartialChunkClones {
                            fn drop(&mut self) {
                                for (_, p) in self.0.values() {
                                    let _ = std::fs::remove_file(p);
                                }
                            }
                        }

                        let mut partial_chunks =
                            PartialChunkClones(HashMap::with_capacity(dirty_chunks.len()));
                        for (&cidx, (cf, _)) in dirty_chunks {
                            let clen = cf.metadata()?.len();
                            let (c_file, c_path, _, _) =
                                self.scratch.clone_from_file("snapc", ino, cf, clen)?;
                            partial_chunks.0.insert(cidx, (c_file, c_path));
                        }
                        let cloned_chunks = std::mem::take(&mut partial_chunks.0);
                        FrozenInode::FileChunked {
                            base_extent: Arc::clone(base_extent),
                            dirty_chunks: cloned_chunks,
                            logical_size: *logical_size,
                            base_valid_len: *base_valid_len,
                            attrs: live_attrs,
                        }
                    }
                },
            };
            partial_frozen.0.insert(ino, fi);
        }

        let frozen_inodes = std::mem::take(&mut partial_frozen.0);
        let sealed_active = std::mem::take(&mut g.active);
        let frozen = Arc::new(FrozenLayer {
            base_epoch,
            frozen_gen,
            base_root,
            entries: sealed_active.entries,
            opaque_dirs: sealed_active.opaque_dirs,
            dirty_inodes: sealed_active.dirty_inodes,
            frozen_inodes,
            parent_of: g.parent_of.clone(),
            unlinked: unlinked_set,
        });
        g.frozen = Some(Arc::clone(&frozen));
        Ok(frozen)
    }

    /// Roll back an in-flight sealed snapshot matching `frozen_gen`, merging `frozen` back
    /// under `active` (preserving post-seal active mutations and never resurrecting unlinked
    /// inodes) and clearing `g.frozen` so subsequent snapshots are not wedged.
    pub fn abort_snapshot(&self, frozen_gen: u64) -> bool {
        let old_frozen = {
            let _commit_guard = self.snapshot_commit_lock.lock();
            self.abort_snapshot_locked(frozen_gen)
        };
        let aborted = old_frozen.is_some();
        drop(old_frozen);
        aborted
    }

    fn abort_snapshot_locked(&self, frozen_gen: u64) -> Option<Arc<FrozenLayer>> {
        let _io_guard = self.io_gate.write();
        let mut g = self.inner.write();
        if !g
            .frozen
            .as_ref()
            .is_some_and(|f| f.frozen_gen == frozen_gen)
        {
            return None;
        }
        let frozen = g.frozen.take().expect("checked above");

        // 1. Merge `frozen.entries` UNDER `g.active.entries` BEFORE merging `frozen.opaque_dirs`
        //    so pre-seal entries inside a pre-seal opaque dir are preserved while entries
        //    shadowed by post-seal active mutations or post-seal opaque dirs stay masked.
        for ((parent_ino, name), entry) in &frozen.entries {
            if g.active.opaque_dirs.contains(parent_ino) {
                continue;
            }
            if !g.inodes.get(parent_ino).is_some_and(|r| !r.unlinked) {
                continue;
            }
            let key = (*parent_ino, name.clone());
            if g.active.entries.contains_key(&key) {
                continue;
            }
            match entry {
                DeltaEntry::Whiteout => {
                    g.active.entries.insert(key, DeltaEntry::Whiteout);
                }
                DeltaEntry::Present(ino) => {
                    if g.inodes.get(ino).is_some_and(|r| !r.unlinked) {
                        g.active.entries.insert(key, DeltaEntry::Present(*ino));
                    }
                }
                DeltaEntry::SubtreeBind { ino, shard_id } => {
                    if let Some(rec) = g.inodes.get(ino).filter(|r| !r.unlinked) {
                        let cur_shard = match &rec.state {
                            InodeState::Dir {
                                base_shard: Some(sid),
                                ..
                            } => *sid,
                            _ => *shard_id,
                        };
                        g.active.entries.insert(
                            key,
                            DeltaEntry::SubtreeBind {
                                ino: *ino,
                                shard_id: cur_shard,
                            },
                        );
                    }
                }
            }
        }

        // 2. Merge surviving `frozen.opaque_dirs` into `g.active.opaque_dirs`.
        for &dir_ino in &frozen.opaque_dirs {
            if g.inodes.get(&dir_ino).is_some_and(|r| !r.unlinked) {
                g.active.opaque_dirs.insert(dir_ino);
            }
        }

        // 3. Merge surviving `frozen.dirty_inodes` into `g.active.dirty_inodes`.
        for &ino in &frozen.dirty_inodes {
            if g.inodes.get(&ino).is_some_and(|r| !r.unlinked) {
                g.active.dirty_inodes.insert(ino);
            }
        }

        g.dirty_gen = g.dirty_gen.wrapping_add(1);
        Some(frozen)
    }

    /// Phase 3 of `SNAPSHOT`: Atomically commit a `RebasePlan`, preserving exact `st_ino`
    /// and keeping any post-seal `active` mutations untouched.
    pub fn advance_base(&self, plan: RebasePlan) -> Result<bool, FsError> {
        let (advanced, old_frozen, old_scratch_paths, promoted_file_inos) = {
            let _commit_guard = self.snapshot_commit_lock.lock();
            self.advance_base_locked(plan)
        };
        drop(old_frozen);
        for p in old_scratch_paths {
            self.scratch.remove_scratch_file(&p);
        }
        if advanced && !promoted_file_inos.is_empty() {
            let hook = self.invalidation_hook.lock().clone();
            if let Some(hook) = hook {
                hook(&promoted_file_inos);
            }
        }
        Ok(advanced)
    }

    fn advance_base_locked(
        &self,
        plan: RebasePlan,
    ) -> (bool, Option<Arc<FrozenLayer>>, Vec<PathBuf>, Vec<InodeId>) {
        let mut old_scratch_paths = Vec::new();
        let mut promoted_file_inos = Vec::new();
        let mut g = self.inner.write();
        let Some(ref frozen) = g.frozen else {
            return (false, None, old_scratch_paths, promoted_file_inos);
        };
        if g.base_epoch != plan.base_epoch || frozen.frozen_gen != plan.frozen_gen {
            return (false, None, old_scratch_paths, promoted_file_inos);
        }

            g.base_root = plan.new_base_root;
            g.base_epoch += 1;

            for (&dir_ino, &new_shard) in &plan.dir_rebases {
                let still_dirty = g.active.dirty_inodes.contains(&dir_ino);
                if let Some(rec) = g.inodes.get_mut(&dir_ino) {
                    if let InodeState::Dir {
                        base_shard,
                        meta_dirty,
                        ..
                    } = &mut rec.state
                    {
                        *base_shard = Some(new_shard);
                        if !still_dirty {
                            *meta_dirty = false;
                        }
                    }
                }
            }

            // Keep any post-seal `SubtreeBind` entries in `active` in sync with rebased directory
            // shards so a subsequent snapshot cannot roll a renamed directory back to its pre-rebase shard.
            for entry in g.active.entries.values_mut() {
                if let DeltaEntry::SubtreeBind { ino, shard_id } = entry {
                    if let Some(&new_shard) = plan.dir_rebases.get(ino) {
                        *shard_id = new_shard;
                    }
                }
            }

            // Promote frozen files back to BaseFile ONLY if NOT re-dirtied in `active`!
            for (file_ino, promoted) in plan.file_rebases {
                if g.active.dirty_inodes.contains(&file_ino) {
                    continue;
                }
                if let Some(rec) = g.inodes.get_mut(&file_ino) {
                    if rec.unlinked {
                        continue;
                    }
                    let old_state = match promoted {
                        PromotedFileTarget::BaseBlob {
                            content_id,
                            size,
                            attrs,
                        } => std::mem::replace(
                            &mut rec.state,
                            InodeState::File {
                                backing: FileBacking::BaseBlob { content_id, size },
                                attrs,
                                meta_dirty: false,
                            },
                        ),
                        PromotedFileTarget::BaseInline {
                            shard,
                            inline_off,
                            size,
                            content_id,
                            attrs,
                        } => std::mem::replace(
                            &mut rec.state,
                            InodeState::File {
                                backing: FileBacking::BaseInline {
                                    shard,
                                    inline_off,
                                    size,
                                    content_id,
                                },
                                attrs,
                                meta_dirty: false,
                            },
                        ),
                        PromotedFileTarget::Chunked { extent, attrs } => {
                            let sz = extent.file_size();
                            std::mem::replace(
                                &mut rec.state,
                                InodeState::File {
                                    backing: FileBacking::Chunked {
                                        base_extent: extent,
                                        dirty_chunks: HashMap::new(),
                                        logical_size: sz,
                                        base_valid_len: sz,
                                    },
                                    attrs,
                                    meta_dirty: false,
                                },
                            )
                        }
                    };
                    promoted_file_inos.push(file_ino);
                    if rec.open_handles == 0 {
                        collect_scratch_paths(&old_state, &mut old_scratch_paths);
                    }
                }
            }

            for (parent, name) in plan.removed_bindings {
                if !g.active.entries.contains_key(&(parent, name.clone())) {
                    g.dentries.remove(&(parent, name));
                }
            }
            for (parent, name, ino) in plan.retained_bindings {
                if !g.active.entries.contains_key(&(parent, name.clone())) {
                    g.dentries.insert((parent, name), ino);
                }
            }

            let old_frozen = g.frozen.take();
            (true, old_frozen, old_scratch_paths, promoted_file_inos)
    }

    /// Execute the full 3-phase `SNAPSHOT` (seal -> async materialize -> atomic pin + `ADVANCE_BASE`).
    pub fn snapshot(&self, pin_name: Option<&str>) -> Result<SnapshotResult, FsError> {
        if let Some(name) = pin_name {
            merklefs_cas::validate_root_name(name)?;
        }

        let t0 = Instant::now();
        let frozen = self.seal_snapshot()?;
        let frozen_gen = frozen.frozen_gen;
        let seal_us = t0.elapsed().as_micros() as u64;

        let t1 = Instant::now();
        let plan = match materialize_snapshot(self.cas.as_ref(), &frozen) {
            Ok(plan) => plan,
            Err(e) => {
                self.abort_snapshot(frozen_gen);
                drop(frozen);
                return Err(e);
            }
        };
        let materialize_us = t1.elapsed().as_micros() as u64;

        let new_root_shard_id = plan.new_base_root;
        let changed_files = plan.changed_files;
        // Hold a GC lease on `new_root_shard_id` until optional `pin_root` + `advance_base` finish.
        let _root_lease = self
            .cas
            .pin_object_lease(ObjectKind::DirShard, new_root_shard_id);

        let t2 = Instant::now();
        let (old_frozen, old_scratch_paths, promoted_file_inos) = {
            let _commit_guard = self.snapshot_commit_lock.lock();
            let still_current = {
                let g = self.inner.read();
                g.base_epoch == plan.base_epoch
                    && g.frozen
                        .as_ref()
                        .is_some_and(|f| f.frozen_gen == plan.frozen_gen)
            };
            if !still_current {
                drop(_commit_guard);
                drop(frozen);
                return Err(FsError::Busy(
                    "snapshot base advanced or aborted concurrently",
                ));
            }
            if let Some(name) = pin_name {
                if let Err(e) = self.cas.pin_root(name, new_root_shard_id) {
                    let aborted_frozen = self.abort_snapshot_locked(frozen_gen);
                    drop(_commit_guard);
                    drop(aborted_frozen);
                    drop(frozen);
                    return Err(FsError::Cas(e));
                }
            }
            let (advanced, old_frozen, old_scratch_paths, promoted_file_inos) =
                self.advance_base_locked(plan);
            if !advanced {
                drop(_commit_guard);
                drop(old_frozen);
                drop(frozen);
                return Err(FsError::Busy(
                    "snapshot base advanced or aborted concurrently",
                ));
            }
            (old_frozen, old_scratch_paths, promoted_file_inos)
        };
        drop(old_frozen);
        drop(frozen);
        for p in old_scratch_paths {
            self.scratch.remove_scratch_file(&p);
        }
        if !promoted_file_inos.is_empty() {
            let hook = self.invalidation_hook.lock().clone();
            if let Some(hook) = hook {
                hook(&promoted_file_inos);
            }
        }
        let advance_us = t2.elapsed().as_micros() as u64;

        Ok(SnapshotResult {
            new_root_shard_id,
            seal_us,
            materialize_us,
            advance_us,
            changed_files,
        })
    }

    /// Atomically replace the subtree at `rel_path` with `new_shard_id`, detaching any old
    /// subtree deltas cleanly so future `SNAPSHOT`s cannot resurrect them.
    pub fn swap_subtree(
        &self,
        rel_path: &[&[u8]],
        new_shard_id: Hash256,
    ) -> Result<SwapResult, FsError> {
        if self.cfg.read_only {
            return Err(FsError::ReadOnly);
        }
        if rel_path.is_empty() {
            return Err(FsError::InvalidArg("swap_subtree path must not be empty"));
        }
        for &comp in rel_path {
            validate_entry_name(comp).map_err(|_| FsError::InvalidArg("invalid path component"))?;
        }
        // Validate new shard exists before mutating mount state.
        let _ = self.cas.ensure_dir_shard(new_shard_id)?;

        let leaf_name = rel_path[rel_path.len() - 1];
        loop {
            // Resolve parent chain and existing leaf outside write-lock.
            let mut chain: Vec<(InodeId, &[u8], InodeId)> = Vec::with_capacity(rel_path.len() - 1);
            let mut parent_ino = ROOT_INO;
            for &comp in &rel_path[..rel_path.len() - 1] {
                let (child_ino, attrs) = self.lookup(parent_ino, comp)?;
                if attrs.kind != EntryKind::Dir {
                    return Err(FsError::NotDir);
                }
                chain.push((parent_ino, comp, child_ino));
                parent_ino = child_ino;
            }

            let leaf_res = match self.lookup_for_mutation(parent_ino, leaf_name) {
                Ok(r) => r,
                Err(FsError::NotFound) if !chain.is_empty() => continue,
                Err(e) => return Err(e),
            };

            let now = InodeAttrs::now_ns();
            let mut scratch_to_remove = Vec::new();
            let new_ino = {
                let mut g = self.inner.write();

                // Revalidate the entire parent chain under write lock.
                let mut chain_valid = true;
                for &(p, comp, expected_child) in &chain {
                    match g.resolve_live_in_memory(p, comp) {
                        Ok(Ok(Some(live_child))) if live_child == expected_child => {
                            if !matches!(
                                g.inodes.get(&live_child).filter(|r| !r.unlinked).map(|r| r.state.kind()),
                                Some(EntryKind::Dir)
                            ) {
                                chain_valid = false;
                                break;
                            }
                        }
                        _ => {
                            chain_valid = false;
                            break;
                        }
                    }
                }
                if !chain_valid {
                    continue;
                }

                // Revalidate the leaf binding under write lock.
                let live_old_target = match leaf_res {
                    LookupResolution::Found { ino: old_ino, .. } => {
                        match g.resolve_live_in_memory(parent_ino, leaf_name)? {
                            Ok(Some(live_old)) if live_old == old_ino => Some(live_old),
                            _ => continue,
                        }
                    }
                    LookupResolution::Absent { checked_base_shard } => {
                        match g.resolve_live_in_memory(parent_ino, leaf_name)? {
                            Ok(None) => None,
                            Err(cur_sid) if checked_base_shard == Some(cur_sid) => None,
                            _ => continue,
                        }
                    }
                };

                if let Some(old_ino) = live_old_target {
                    if g.parent_of
                        .get(&old_ino)
                        .is_some_and(|(p, n)| *p == parent_ino && n.as_slice() == leaf_name)
                    {
                        g.parent_of.remove(&old_ino);
                    }
                    g.active.dirty_inodes.remove(&old_ino);
                    if let Some(rec) = g.inodes.get_mut(&old_ino) {
                        rec.unlinked = true;
                        if rec.nlookup == 0 && rec.open_handles == 0 {
                            if let Some(removed) = g.inodes.remove(&old_ino) {
                                collect_scratch_paths(&removed.state, &mut scratch_to_remove);
                                g.dir_gens.remove(&old_ino);
                            }
                        }
                    }
                }

                let new_ino = g.alloc_synthetic_ino();
                g.inodes.insert(
                    new_ino,
                    InodeRecord::new(
                        new_ino,
                        InodeState::Dir {
                            base_shard: Some(new_shard_id),
                            attrs: InodeAttrs::dir(0o755, now),
                            meta_dirty: false,
                        },
                    ),
                );
                g.active.entries.insert(
                    (parent_ino, leaf_name.to_vec()),
                    DeltaEntry::SubtreeBind {
                        ino: new_ino,
                        shard_id: new_shard_id,
                    },
                );
                g.dentries.insert((parent_ino, leaf_name.to_vec()), new_ino);
                g.parent_of
                    .insert(new_ino, (parent_ino, leaf_name.to_vec()));
                g.bump_dir_mtime(parent_ino);
                new_ino
            };

            for p in scratch_to_remove {
                self.scratch.remove_scratch_file(&p);
            }
            return Ok(SwapResult {
                parent_ino,
                leaf_name: leaf_name.to_vec(),
                new_subtree_ino: new_ino,
            });
        }
    }

    /// Record a `root_shard_id` that is known to have a validated trigram index so subsequent
    /// `SNAPSHOT` / `ADVANCE_BASE` operations can reuse it via metadata-only Merkle diff.
    pub fn note_indexed_root(&self, root: Hash256) {
        let mut g = self.inner.write();
        g.last_indexed_root = Some(root);
    }

    /// Capture a lock-free, root-reachable `SearchOverlaySnapshot` under one brief read lock
    /// with zero CAS I/O. Caller must never hold the mount lock across search/hydration.
    pub fn search_overlay(&self) -> SearchOverlaySnapshot {
        let g = self.inner.read();
        let mut interesting_dirs: HashSet<InodeId> = HashSet::new();
        interesting_dirs.insert(ROOT_INO);
        let mut dirty_files: HashSet<InodeId> = HashSet::new();

        let mark_reachable =
            |start_ino: InodeId, interesting_dirs: &mut HashSet<InodeId>| -> bool {
                let mut chain = Vec::new();
                let mut cur = start_ino;
                let mut hops = 0usize;
                while cur != ROOT_INO {
                    if hops > MAX_NAMESPACE_DEPTH * 2 {
                        return false;
                    }
                    let Some(rec) = g.inodes.get(&cur) else {
                        return false;
                    };
                    if rec.unlinked {
                        return false;
                    }
                    let Some((parent, name)) = g.parent_of.get(&cur) else {
                        return false;
                    };
                    let resolved = match g.resolve_overlay_entry(*parent, name) {
                        OverlayLookup::Found(ino) => Some(ino),
                        OverlayLookup::Whiteout | OverlayLookup::OpaqueStop => None,
                        OverlayLookup::Fallthrough => {
                            g.dentries.get(&(*parent, name.clone())).copied()
                        }
                    };
                    if resolved != Some(cur) {
                        return false;
                    }
                    chain.push(*parent);
                    cur = *parent;
                    hops += 1;
                }
                for dir in chain {
                    interesting_dirs.insert(dir);
                }
                true
            };

        for &(parent_ino, _) in g.active.entries.keys() {
            if mark_reachable(parent_ino, &mut interesting_dirs) {
                interesting_dirs.insert(parent_ino);
            }
        }
        for &dir_ino in &g.active.opaque_dirs {
            if mark_reachable(dir_ino, &mut interesting_dirs) {
                interesting_dirs.insert(dir_ino);
            }
        }
        for &ino in &g.active.dirty_inodes {
            if mark_reachable(ino, &mut interesting_dirs) {
                if let Some(rec) = g.inodes.get(&ino) {
                    match rec.state.kind() {
                        EntryKind::File => {
                            dirty_files.insert(ino);
                        }
                        EntryKind::Dir => {
                            interesting_dirs.insert(ino);
                        }
                        _ => {}
                    }
                }
            }
        }

        if let Some(ref frozen) = g.frozen {
            for &(parent_ino, _) in frozen.entries.keys() {
                if mark_reachable(parent_ino, &mut interesting_dirs) {
                    interesting_dirs.insert(parent_ino);
                }
            }
            for &dir_ino in &frozen.opaque_dirs {
                if mark_reachable(dir_ino, &mut interesting_dirs) {
                    interesting_dirs.insert(dir_ino);
                }
            }
            for &ino in &frozen.dirty_inodes {
                if mark_reachable(ino, &mut interesting_dirs) {
                    if let Some(rec) = g.inodes.get(&ino) {
                        match rec.state.kind() {
                            EntryKind::File => {
                                dirty_files.insert(ino);
                            }
                            EntryKind::Dir => {
                                interesting_dirs.insert(ino);
                            }
                            _ => {}
                        }
                    }
                }
            }
        }

        // Index interesting dentries by parent once so top-down walk is O(|dentries|).
        let mut dentries_by_parent: HashMap<InodeId, Vec<(Vec<u8>, InodeId)>> = HashMap::new();
        for ((p, name), &cino) in &g.dentries {
            if interesting_dirs.contains(p)
                && (interesting_dirs.contains(&cino) || dirty_files.contains(&cino))
            {
                dentries_by_parent
                    .entry(*p)
                    .or_default()
                    .push((name.clone(), cino));
            }
        }

        let root_overlay = build_overlay_dir(
            &g,
            ROOT_INO,
            0,
            &interesting_dirs,
            &dirty_files,
            &dentries_by_parent,
        );

        SearchOverlaySnapshot {
            base_root: g.base_root,
            last_indexed_root: g.last_indexed_root,
            base_epoch: g.base_epoch,
            dirty_gen: g.dirty_gen,
            root_overlay,
        }
    }

    /// Read up to `max_bytes` from a live regular file inode safely (lock-per-call via `read()`).
    /// Returns `Ok(None)` if the inode was concurrently unlinked or is not a regular file.
    pub fn read_file_bytes(
        &self,
        ino: InodeId,
        max_bytes: usize,
    ) -> Result<Option<(Vec<u8>, bool)>, FsError> {
        let size = {
            let g = self.inner.read();
            let Some(rec) = g.inodes.get(&ino) else {
                return Ok(None);
            };
            if rec.unlinked || rec.state.kind() != EntryKind::File {
                return Ok(None);
            }
            rec.live_attrs().size
        };
        let to_read = (size as usize).min(max_bytes);
        let truncated = (size as usize) > max_bytes;
        let mut out = Vec::with_capacity(to_read);
        let mut off = 0u64;
        while out.len() < to_read {
            let want = (to_read - out.len()).min(256 * 1024);
            match self.read(ino, off, want) {
                Ok(chunk) if chunk.is_empty() => break,
                Ok(chunk) => {
                    off += chunk.len() as u64;
                    out.extend_from_slice(&chunk);
                }
                Err(FsError::NotFound) => return Ok(None),
                Err(e) => return Err(e),
            }
        }
        Ok(Some((out, truncated)))
    }
}

fn build_overlay_dir(
    g: &MountInner,
    dir_ino: InodeId,
    depth: usize,
    interesting_dirs: &HashSet<InodeId>,
    dirty_files: &HashSet<InodeId>,
    dentries_by_parent: &HashMap<InodeId, Vec<(Vec<u8>, InodeId)>>,
) -> OverlayDir {
    if depth > MAX_NAMESPACE_DEPTH {
        return OverlayDir::default();
    }
    let active_opaque = g.active.opaque_dirs.contains(&dir_ino);
    let frozen_opaque = g
        .frozen
        .as_ref()
        .is_some_and(|f| f.opaque_dirs.contains(&dir_ino));
    let opaque_base = active_opaque || frozen_opaque;

    let mut names: HashSet<Vec<u8>> = HashSet::new();
    for (p, name) in g.active.entries.keys() {
        if *p == dir_ino {
            names.insert(name.clone());
        }
    }
    if !active_opaque {
        if let Some(ref frozen) = g.frozen {
            for (p, name) in frozen.entries.keys() {
                if *p == dir_ino {
                    names.insert(name.clone());
                }
            }
        }
    }
    if !opaque_base {
        if let Some(list) = dentries_by_parent.get(&dir_ino) {
            for (name, _) in list {
                names.insert(name.clone());
            }
        }
    }

    let mut children = BTreeMap::new();
    for name in names {
        let key = (dir_ino, name.clone());
        if let Some(ent) = g.active.entries.get(&key) {
            let child = classify_delta_entry(
                g,
                ent,
                depth,
                interesting_dirs,
                dirty_files,
                dentries_by_parent,
            );
            children.insert(name, child);
            continue;
        }
        if active_opaque {
            continue;
        }
        if let Some(ref frozen) = g.frozen {
            if let Some(ent) = frozen.entries.get(&key) {
                let child = classify_delta_entry(
                    g,
                    ent,
                    depth,
                    interesting_dirs,
                    dirty_files,
                    dentries_by_parent,
                );
                children.insert(name, child);
                continue;
            }
        }
        if frozen_opaque {
            continue;
        }
        if let Some(&cino) = g.dentries.get(&key) {
            let Some(rec) = g.inodes.get(&cino) else {
                continue;
            };
            if rec.unlinked {
                continue;
            }
            match rec.state.kind() {
                EntryKind::File => {
                    if dirty_files.contains(&cino) {
                        children.insert(
                            name,
                            OverlayChild::LiveFile {
                                ino: cino,
                                size: rec.live_attrs().size,
                            },
                        );
                    }
                }
                EntryKind::Dir => {
                    if interesting_dirs.contains(&cino) {
                        let sub = build_overlay_dir(
                            g,
                            cino,
                            depth + 1,
                            interesting_dirs,
                            dirty_files,
                            dentries_by_parent,
                        );
                        if sub.opaque_base {
                            children.insert(name, OverlayChild::OpaqueDir(sub));
                        } else if !sub.children.is_empty() {
                            children.insert(name, OverlayChild::PassthroughDir(sub));
                        }
                    }
                }
                EntryKind::Symlink | EntryKind::RadixChild => {}
            }
        }
    }

    OverlayDir {
        opaque_base,
        children,
    }
}

fn classify_delta_entry(
    g: &MountInner,
    ent: &DeltaEntry,
    depth: usize,
    interesting_dirs: &HashSet<InodeId>,
    dirty_files: &HashSet<InodeId>,
    dentries_by_parent: &HashMap<InodeId, Vec<(Vec<u8>, InodeId)>>,
) -> OverlayChild {
    let ino = match ent {
        DeltaEntry::Whiteout => return OverlayChild::Hidden,
        DeltaEntry::Present(ino) | DeltaEntry::SubtreeBind { ino, .. } => *ino,
    };
    let Some(rec) = g.inodes.get(&ino) else {
        return OverlayChild::Hidden;
    };
    if rec.unlinked {
        return OverlayChild::Hidden;
    }
    match &rec.state {
        InodeState::File { .. } => OverlayChild::LiveFile {
            ino,
            size: rec.live_attrs().size,
        },
        InodeState::Symlink { .. } => OverlayChild::Hidden,
        InodeState::Dir { base_shard, .. } => {
            let sub = build_overlay_dir(
                g,
                ino,
                depth + 1,
                interesting_dirs,
                dirty_files,
                dentries_by_parent,
            );
            if sub.opaque_base {
                OverlayChild::OpaqueDir(sub)
            } else if let Some(shard_id) = *base_shard {
                // Always read LIVE `base_shard` from `InodeState::Dir` (fresh even after advance_base!).
                OverlayChild::SubtreeRoot {
                    shard_id,
                    sub_overlay: sub,
                }
            } else {
                OverlayChild::OpaqueDir(sub)
            }
        }
    }
}

fn validate_chunked_file_size(size: u64, chunk_size: u32) -> Result<u32, FsError> {
    let cs = chunk_size as u64;
    let chunks = size.div_ceil(cs);
    if chunks > MAX_EXTENT_CHUNKS as u64 {
        return Err(FsError::FileTooLarge);
    }
    Ok(chunks as u32)
}

fn frozen_inode_kind(fi: &FrozenInode) -> EntryKind {
    match fi {
        FrozenInode::Dir { .. } => EntryKind::Dir,
        FrozenInode::Symlink { .. } => EntryKind::Symlink,
        _ => EntryKind::File,
    }
}

fn collect_scratch_paths(state: &InodeState, out: &mut Vec<PathBuf>) {
    match state {
        InodeState::File {
            backing: FileBacking::DirtyScratch { scratch_path, .. },
            ..
        } => out.push(scratch_path.clone()),
        InodeState::File {
            backing: FileBacking::Chunked { dirty_chunks, .. },
            ..
        } => {
            for (_, p) in dirty_chunks.values() {
                out.push(p.clone());
            }
        }
        _ => {}
    }
}

fn read_full_at(file: &File, buf: &mut [u8], offset: u64) -> std::io::Result<usize> {
    let mut done = 0;
    while done < buf.len() {
        let n = file.read_at(&mut buf[done..], offset + done as u64)?;
        if n == 0 {
            break;
        }
        done += n;
    }
    Ok(done)
}

fn write_full_at(file: &File, buf: &[u8], offset: u64) -> std::io::Result<()> {
    let mut done = 0;
    while done < buf.len() {
        let n = file.write_at(&buf[done..], offset + done as u64)?;
        if n == 0 {
            return Err(std::io::Error::new(
                std::io::ErrorKind::WriteZero,
                "short write_at",
            ));
        }
        done += n;
    }
    Ok(())
}
