//! Async Phase-2 snapshot materializer:
//! - Operates strictly on the immutable `FrozenLayer` (never reads live mutable `inodes`).
//! - Promotes frozen scratch clones & dirty chunks into the shared CAS using frozen v1 constants.
//! - Verifies reachability from `ROOT_INO` (never resurrects unlinked or detached-subtree deltas).
//! - Performs surgical bottom-up Prolly path-copying along ONLY modified ancestor chains.
//! - Produces a `RebasePlan` for atomic `ADVANCE_BASE` that preserves exact `st_ino`.

use std::collections::{HashMap, HashSet};
use std::fs::File;
use std::io::{Read, Seek, SeekFrom};
use std::os::unix::fs::FileExt;

use merklefs_cas::CasStore;
use merklefs_delta::{
    DeltaEntry, FrozenInode, FrozenLayer, InodeAttrs, InodeId, PromotedFileTarget, RebasePlan,
    ROOT_INO,
};
use merklefs_format::{
    build_prolly_dir, lookup_prolly_dir, update_prolly_dir, DirEntryInput, ExtentShardBuilder,
    Hash256, CHUNK_THRESHOLD_BYTES, DEFAULT_CHUNK_SIZE, INLINE_MAX_BYTES, MAX_EXTENT_CHUNKS,
};

use crate::error::FsError;
use crate::ingest::ingest_chunked_reader;

/// Materialize an immutable `FrozenLayer` into durable CAS shards/blobs and return a `RebasePlan`.
pub fn materialize_snapshot(
    cas: &CasStore,
    frozen: &FrozenLayer,
) -> Result<RebasePlan, FsError> {
    // 1. Collect all modified directories (parents of modified entries, opaque dirs, or dirs
    //    whose own metadata changed) that are still reachable from ROOT_INO in `frozen`.
    let mut touched_dirs: HashSet<InodeId> = HashSet::new();
    for &(parent, _) in frozen.entries.keys() {
        touched_dirs.insert(parent);
    }
    for &dir_ino in &frozen.opaque_dirs {
        touched_dirs.insert(dir_ino);
    }
    for &ino in &frozen.dirty_inodes {
        if let Some((parent, _)) = frozen.parent_of.get(&ino) {
            touched_dirs.insert(*parent);
        } else if ino == ROOT_INO {
            touched_dirs.insert(ROOT_INO);
        }
    }

    // Walk every touched dir back to ROOT_INO, verifying reachability in `frozen` so
    // unlinked or SWAP_SUBTREE-detached deltas are never resurrected.
    let mut dir_depths: HashMap<InodeId, usize> = HashMap::new();
    let mut reachable_dirs: HashSet<InodeId> = HashSet::new();
    for &d in &touched_dirs {
        if let Some(chain) = ancestor_chain_to_root(d, frozen) {
            for (depth, &anc) in chain.iter().rev().enumerate() {
                dir_depths.insert(anc, depth);
                reachable_dirs.insert(anc);
            }
        }
    }

    if reachable_dirs.is_empty() {
        return Ok(RebasePlan {
            base_epoch: frozen.base_epoch,
            frozen_gen: frozen.frozen_gen,
            new_base_root: frozen.base_root,
            dir_rebases: HashMap::new(),
            file_rebases: HashMap::new(),
            retained_bindings: Vec::new(),
            removed_bindings: Vec::new(),
            changed_files: 0,
        });
    }

    // Group entries per reachable parent dir.
    let mut edits_by_parent: HashMap<InodeId, Vec<(Vec<u8>, DeltaEntry)>> = HashMap::new();
    for ((parent, name), entry) in &frozen.entries {
        if reachable_dirs.contains(parent) {
            edits_by_parent
                .entry(*parent)
                .or_default()
                .push((name.clone(), entry.clone()));
        }
    }
    // Also include files whose data/metadata changed in place without a new dentry entry.
    for &ino in &frozen.dirty_inodes {
        if frozen.unlinked.contains(&ino) {
            continue;
        }
        if let Some((parent, name)) = frozen.parent_of.get(&ino) {
            if reachable_dirs.contains(parent) && !frozen.entries.contains_key(&(*parent, name.clone()))
            {
                edits_by_parent
                    .entry(*parent)
                    .or_default()
                    .push((name.clone(), DeltaEntry::Present(ino)));
            }
        }
    }

    // 2. Process reachable directories bottom-up (deepest depth first).
    let mut sorted_dirs: Vec<(usize, InodeId)> = reachable_dirs
        .iter()
        .map(|&d| (dir_depths[&d], d))
        .collect();
    sorted_dirs.sort_by(|a, b| b.0.cmp(&a.0).then_with(|| a.1.cmp(&b.1)));

    let mut dir_rebases: HashMap<InodeId, Hash256> = HashMap::new();
    let mut file_rebases: HashMap<InodeId, PromotedFileTarget> = HashMap::new();
    let mut retained_bindings: Vec<(InodeId, Vec<u8>, InodeId)> = Vec::new();
    let mut removed_bindings: Vec<(InodeId, Vec<u8>)> = Vec::new();
    let mut changed_files: usize = 0;

    for (_depth, dir_ino) in sorted_dirs {
        let is_opaque = frozen.opaque_dirs.contains(&dir_ino);
        let old_base_shard: Option<Hash256> = if is_opaque {
            None
        } else if dir_ino == ROOT_INO {
            Some(frozen.base_root)
        } else if let Some(FrozenInode::Dir { base_shard, .. }) = frozen.frozen_inodes.get(&dir_ino)
        {
            *base_shard
        } else {
            None
        };

        // Gather all edits for `dir_ino`: direct entries + any child dir that was rebuilt below.
        let mut edit_map: HashMap<Vec<u8>, Option<DirEntryInput>> = HashMap::new();
        let mut inline_rebased_files: Vec<(InodeId, Vec<u8>, InodeAttrs, Hash256)> = Vec::new();

        // First, propagate any rebuilt child directories whose parent is `dir_ino`.
        for (&child_ino, &new_child_shard) in &dir_rebases {
            if child_ino == ROOT_INO {
                continue;
            }
            if let Some((parent, name)) = frozen.parent_of.get(&child_ino) {
                if *parent == dir_ino {
                    let attrs = match frozen.frozen_inodes.get(&child_ino) {
                        Some(FrozenInode::Dir { attrs, .. }) => *attrs,
                        _ => InodeAttrs::dir(0o755, InodeAttrs::now_ns()),
                    };
                    edit_map.insert(
                        name.clone(),
                        Some(DirEntryInput::dir(
                            name.clone(),
                            attrs.mode,
                            attrs.mtime_ns,
                            new_child_shard,
                        )),
                    );
                    retained_bindings.push((dir_ino, name.clone(), child_ino));
                }
            }
        }

        // Next, apply all explicit entries in `dir_ino`.
        if let Some(dir_edits) = edits_by_parent.get(&dir_ino) {
            for (name, delta_ent) in dir_edits {
                match delta_ent {
                    DeltaEntry::Whiteout => {
                        edit_map.insert(name.clone(), None);
                        removed_bindings.push((dir_ino, name.clone()));
                    }
                    DeltaEntry::SubtreeBind { ino, shard_id } => {
                        let actual_shard = dir_rebases
                            .get(ino)
                            .copied()
                            .or_else(|| match frozen.frozen_inodes.get(ino) {
                                Some(FrozenInode::Dir {
                                    base_shard: Some(s),
                                    ..
                                }) => Some(*s),
                                _ => None,
                            })
                            .unwrap_or(*shard_id);
                        let attrs = match frozen.frozen_inodes.get(ino) {
                            Some(FrozenInode::Dir { attrs, .. }) => *attrs,
                            _ => InodeAttrs::dir(0o755, InodeAttrs::now_ns()),
                        };
                        edit_map.insert(
                            name.clone(),
                            Some(DirEntryInput::dir(
                                name.clone(),
                                attrs.mode,
                                attrs.mtime_ns,
                                actual_shard,
                            )),
                        );
                        retained_bindings.push((dir_ino, name.clone(), *ino));
                    }
                    DeltaEntry::Present(child_ino) => {
                        if frozen.unlinked.contains(child_ino) {
                            continue;
                        }
                        // If child is a dir already propagated above, keep its updated shard.
                        if dir_rebases.contains_key(child_ino) {
                            continue;
                        }
                        let Some(fi) = frozen.frozen_inodes.get(child_ino) else {
                            continue;
                        };
                        match fi {
                            FrozenInode::Dir { base_shard, attrs } => {
                                let child_shard = match base_shard {
                                    Some(s) => *s,
                                    None => build_prolly_dir(&[], cas)?,
                                };
                                edit_map.insert(
                                    name.clone(),
                                    Some(DirEntryInput::dir(
                                        name.clone(),
                                        attrs.mode,
                                        attrs.mtime_ns,
                                        child_shard,
                                    )),
                                );
                                retained_bindings.push((dir_ino, name.clone(), *child_ino));
                            }
                            FrozenInode::Symlink { target, attrs } => {
                                edit_map.insert(
                                    name.clone(),
                                    Some(DirEntryInput::symlink(
                                        name.clone(),
                                        attrs.mtime_ns,
                                        target.to_vec(),
                                    )),
                                );
                                retained_bindings.push((dir_ino, name.clone(), *child_ino));
                                changed_files += 1;
                            }
                            FrozenInode::FileBaseBlob { content_id, attrs } => {
                                edit_map.insert(
                                    name.clone(),
                                    Some(DirEntryInput::file_blob(
                                        name.clone(),
                                        attrs.mode,
                                        attrs.size,
                                        attrs.mtime_ns,
                                        *content_id,
                                    )),
                                );
                                retained_bindings.push((dir_ino, name.clone(), *child_ino));
                            }
                            FrozenInode::FileBaseInline {
                                shard,
                                inline_off,
                                size,
                                content_id,
                                attrs,
                            } => {
                                // Extract raw bytes from pinned shard.
                                let data = extract_inline_bytes(shard, *inline_off, *size);
                                edit_map.insert(
                                    name.clone(),
                                    Some(DirEntryInput::file_inline(
                                        name.clone(),
                                        attrs.mode,
                                        attrs.mtime_ns,
                                        data,
                                    )),
                                );
                                inline_rebased_files.push((
                                    *child_ino,
                                    name.clone(),
                                    *attrs,
                                    *content_id,
                                ));
                                retained_bindings.push((dir_ino, name.clone(), *child_ino));
                            }
                            FrozenInode::FileScratch {
                                clone_file,
                                attrs,
                                ..
                            } => {
                                let mut a = *attrs;
                                let actual_size = clone_file.metadata()?.len();
                                a.size = actual_size;
                                changed_files += 1;

                                if actual_size <= INLINE_MAX_BYTES as u64 {
                                    let mut data = vec![0u8; actual_size as usize];
                                    let mut f = clone_file.try_clone()?;
                                    f.seek(SeekFrom::Start(0))?;
                                    f.read_exact(&mut data)?;
                                    let entry = DirEntryInput::file_inline(
                                        name.clone(),
                                        a.mode,
                                        a.mtime_ns,
                                        data,
                                    );
                                    let cid = entry.target_id;
                                    edit_map.insert(name.clone(), Some(entry));
                                    inline_rebased_files.push((*child_ino, name.clone(), a, cid));
                                } else if actual_size <= CHUNK_THRESHOLD_BYTES {
                                    let (cid, len) = cas.put_blob_from_file_local(clone_file)?;
                                    a.size = len;
                                    edit_map.insert(
                                        name.clone(),
                                        Some(DirEntryInput::file_blob(
                                            name.clone(),
                                            a.mode,
                                            len,
                                            a.mtime_ns,
                                            cid,
                                        )),
                                    );
                                    file_rebases.insert(
                                        *child_ino,
                                        PromotedFileTarget::BaseBlob {
                                            content_id: cid,
                                            size: len,
                                            attrs: a,
                                        },
                                    );
                                } else {
                                    let mut f = clone_file.try_clone()?;
                                    f.seek(SeekFrom::Start(0))?;
                                    let ext_id = ingest_chunked_reader(cas, &mut f, actual_size)?;
                                    let ext = cas.ensure_extent_shard(ext_id, Some(actual_size))?;
                                    edit_map.insert(
                                        name.clone(),
                                        Some(DirEntryInput::file_chunked(
                                            name.clone(),
                                            a.mode,
                                            actual_size,
                                            a.mtime_ns,
                                            ext_id,
                                        )),
                                    );
                                    file_rebases.insert(
                                        *child_ino,
                                        PromotedFileTarget::Chunked {
                                            extent: ext,
                                            attrs: a,
                                        },
                                    );
                                }
                                retained_bindings.push((dir_ino, name.clone(), *child_ino));
                            }
                            FrozenInode::FileChunked {
                                base_extent,
                                dirty_chunks,
                                logical_size,
                                base_valid_len,
                                attrs,
                            } => {
                                let mut a = *attrs;
                                a.size = *logical_size;
                                changed_files += 1;

                                let cs = base_extent.chunk_size();
                                let cs_u64 = cs as u64;
                                let new_count_u64 = (*logical_size).div_ceil(cs_u64).max(1);
                                if new_count_u64 > MAX_EXTENT_CHUNKS as u64 {
                                    return Err(FsError::FileTooLarge);
                                }
                                let new_count = new_count_u64 as usize;
                                let mut chunk_ids = Vec::with_capacity(new_count);
                                for idx in 0..new_count {
                                    let chunk_start = (idx as u64) * cs_u64;
                                    let expected_chunk_len = (*logical_size - chunk_start).min(cs_u64);
                                    if let Some((chunk_file, _)) = dirty_chunks.get(&(idx as u32)) {
                                        let actual_len = chunk_file.metadata()?.len();
                                        let copy_len = actual_len.min(expected_chunk_len);
                                        let cid = publish_normalized_chunk(
                                            cas,
                                            chunk_file,
                                            copy_len,
                                            expected_chunk_len,
                                        )?;
                                        chunk_ids.push(cid);
                                    } else if idx < base_extent.chunk_count() {
                                        let valid_base_in_chunk = (*base_valid_len)
                                            .saturating_sub(chunk_start)
                                            .min(expected_chunk_len);
                                        let base_cid = base_extent.chunk_id(idx);
                                        if valid_base_in_chunk == 0 || base_cid.is_zero() {
                                            chunk_ids.push(Hash256::ZERO);
                                        } else {
                                            let orig_chunk_len = base_extent.chunk_len(idx) as u64;
                                            if valid_base_in_chunk == orig_chunk_len
                                                && orig_chunk_len == expected_chunk_len
                                            {
                                                chunk_ids.push(base_cid);
                                            } else {
                                                let cas_fd = cas.ensure_blob(base_cid)?;
                                                let copy_len =
                                                    valid_base_in_chunk.min(cas_fd.size());
                                                let cid = publish_normalized_chunk(
                                                    cas,
                                                    cas_fd.file(),
                                                    copy_len,
                                                    expected_chunk_len,
                                                )?;
                                                chunk_ids.push(cid);
                                            }
                                        }
                                    } else {
                                        chunk_ids.push(Hash256::ZERO);
                                    }
                                }
                                let (ext_id, ext_bytes) =
                                    ExtentShardBuilder::encode(*logical_size, cs, &chunk_ids)?;
                                let ext = cas.put_extent_shard_local(ext_bytes)?;
                                edit_map.insert(
                                    name.clone(),
                                    Some(DirEntryInput::file_chunked(
                                        name.clone(),
                                        a.mode,
                                        *logical_size,
                                        a.mtime_ns,
                                        ext_id,
                                    )),
                                );
                                file_rebases.insert(
                                    *child_ino,
                                    PromotedFileTarget::Chunked {
                                        extent: ext,
                                        attrs: a,
                                    },
                                );
                                retained_bindings.push((dir_ino, name.clone(), *child_ino));
                            }
                        }
                    }
                }
            }
        }

        // Build or surgically Prolly-update `dir_ino`'s canonical shard.
        let new_dir_shard = match old_base_shard {
            Some(old_id) => {
                let edits_vec: Vec<(Vec<u8>, Option<DirEntryInput>)> =
                    edit_map.into_iter().collect();
                update_prolly_dir(old_id, &edits_vec, cas, cas)?
            }
            None => {
                let entries: Vec<DirEntryInput> = edit_map.into_values().flatten().collect();
                build_prolly_dir(&entries, cas)?
            }
        };

        // Resolve inline file pointers in the newly written canonical shard so `ADVANCE_BASE`
        // can transition promoted tiny files directly to `FileBacking::BaseInline`.
        for (child_ino, name, attrs, content_id) in inline_rebased_files {
            if let Some((leaf, idx)) = lookup_prolly_dir(new_dir_shard, &name, cas)? {
                let entry_size = leaf.entry(idx).size as u32;
                let inline_off = find_inline_off(&leaf, idx);
                file_rebases.insert(
                    child_ino,
                    PromotedFileTarget::BaseInline {
                        shard: leaf,
                        inline_off,
                        size: entry_size,
                        content_id,
                        attrs,
                    },
                );
            }
        }

        dir_rebases.insert(dir_ino, new_dir_shard);
    }

    let new_base_root = dir_rebases
        .get(&ROOT_INO)
        .copied()
        .unwrap_or(frozen.base_root);

    Ok(RebasePlan {
        base_epoch: frozen.base_epoch,
        frozen_gen: frozen.frozen_gen,
        new_base_root,
        dir_rebases,
        file_rebases,
        retained_bindings,
        removed_bindings,
        changed_files,
    })
}

fn ancestor_chain_to_root(start: InodeId, frozen: &FrozenLayer) -> Option<Vec<InodeId>> {
    let mut chain = Vec::new();
    let mut cur = start;
    let mut seen = HashSet::new();
    loop {
        if frozen.unlinked.contains(&cur) {
            return None;
        }
        if !seen.insert(cur) {
            return None;
        }
        chain.push(cur);
        if cur == ROOT_INO {
            return Some(chain);
        }
        let (parent, name) = frozen.parent_of.get(&cur)?;
        // Confirm `cur` is not shadowed by a Whiteout or replaced by another inode at `(parent, name)`.
        if let Some(ent) = frozen.entries.get(&(*parent, name.clone())) {
            match ent {
                DeltaEntry::Whiteout => return None,
                DeltaEntry::Present(ino) if *ino != cur => return None,
                DeltaEntry::SubtreeBind { ino, .. } if *ino != cur => return None,
                _ => {}
            }
        }
        cur = *parent;
    }
}

fn extract_inline_bytes(shard: &merklefs_format::ValidatedShard, inline_off: u32, size: u32) -> Vec<u8> {
    let raw = shard.as_bytes();
    let inline_pool_off = u32::from_le_bytes(raw[24..28].try_into().unwrap()) as usize;
    let start = inline_pool_off + inline_off as usize;
    raw[start..start + size as usize].to_vec()
}

pub(crate) fn find_inline_off(shard: &merklefs_format::ValidatedShard, entry_idx: usize) -> u32 {
    let raw = shard.as_bytes();
    let off = 64 + entry_idx * 64;
    u32::from_le_bytes(raw[off + 12..off + 16].try_into().unwrap())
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

/// Publish a canonical chunk of exact length `expected_len` from the first `copy_len` bytes of
/// `src` (zero-padding `[copy_len..expected_len)`), or `Hash256::ZERO` if all bytes are zero.
fn publish_normalized_chunk(
    cas: &CasStore,
    src: &File,
    copy_len: u64,
    expected_len: u64,
) -> Result<Hash256, FsError> {
    debug_assert!(copy_len <= expected_len);
    if copy_len == 0 {
        return Ok(Hash256::ZERO);
    }
    let src_len = src.metadata()?.len();
    if src_len == expected_len && copy_len == expected_len {
        let (cid, _) = cas.put_blob_from_file_local_or_zero(src)?;
        return Ok(cid);
    }

    let mut buf = vec![0u8; expected_len as usize];
    let n = read_full_at(src, &mut buf[..copy_len as usize], 0)?;
    if buf[..n].iter().all(|&b| b == 0) {
        return Ok(Hash256::ZERO);
    }
    Ok(cas.put_blob_bytes_local(&buf)?)
}

// Keep `DEFAULT_CHUNK_SIZE` referenced for chunked snapshot sizing.
const _: u32 = DEFAULT_CHUNK_SIZE;
