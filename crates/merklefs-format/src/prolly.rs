//! Content-defined multi-level Prolly tree over canonical `DirShard`s.
//!
//! Guarantees BOTH:
//! - History-independent canonical Merkle roots (identical final entries => identical `root_shard_id`)
//! - Edit-local O(log N) shard rewrites when inserting/updating/deleting entries in huge directories

use std::collections::BTreeMap;
use std::sync::Arc;

use crate::dir_shard::{
    DirEntryInput, DirShardBuilder, ValidatedShard, DIR_HEADER_LEN, MAX_ROUTING_DEPTH,
    MAX_SHARD_BYTES,
};
use crate::error::FormatError;
use crate::hash::Hash256;

pub const MIN_LEAF_ENTRIES: usize = 32;
pub const MAX_LEAF_ENTRIES: usize = 1024;
/// Low-bit mask on `blake3(name)[0..4]` triggering a Prolly split (~1/256 probability).
pub const PROLLY_SPLIT_MASK: u32 = 0xFF;

/// Minimal storage sink for newly built canonical `DirShard`s.
pub trait ShardSink {
    fn put_shard(&self, id: Hash256, bytes: Vec<u8>) -> Result<(), FormatError>;
}

/// Minimal storage loader for reading validated `DirShard`s during lookup/update/iteration.
pub trait ShardLoader {
    fn get_shard(&self, id: Hash256) -> Result<Arc<ValidatedShard>, FormatError>;
}

#[inline]
fn is_prolly_boundary(name: &[u8]) -> bool {
    let h = blake3::hash(name);
    let v = u32::from_le_bytes(h.as_bytes()[0..4].try_into().unwrap());
    (v & PROLLY_SPLIT_MASK) == 0
}

/// Partition strictly sorted entries into content-defined canonical chunks that each fit
/// within `MAX_LEAF_ENTRIES` and `MAX_SHARD_BYTES`.
fn split_prolly_chunks(entries: &[DirEntryInput]) -> Vec<(usize, usize)> {
    if entries.is_empty() {
        return Vec::new();
    }
    let mut ranges = Vec::new();
    let mut start = 0usize;
    let mut cur_bytes = DIR_HEADER_LEN;
    let mut cur_count = 0usize;

    for (i, e) in entries.iter().enumerate() {
        let cost = e.encoded_bytes_cost();
        if cur_count > 0 && (cur_count >= MAX_LEAF_ENTRIES || cur_bytes + cost > MAX_SHARD_BYTES) {
            ranges.push((start, i));
            start = i;
            cur_bytes = DIR_HEADER_LEN;
            cur_count = 0;
        }
        cur_bytes += cost;
        cur_count += 1;

        if cur_count >= MIN_LEAF_ENTRIES && is_prolly_boundary(&e.name) && i + 1 < entries.len() {
            ranges.push((start, i + 1));
            start = i + 1;
            cur_bytes = DIR_HEADER_LEN;
            cur_count = 0;
        }
    }

    if start < entries.len() {
        ranges.push((start, entries.len()));
    }
    ranges
}

/// Build a canonical single-shard or multi-level Prolly directory from `entries`.
///
/// Sorts `entries` by raw filename bytes if needed; returns `UnsortedOrDuplicateEntry`
/// if duplicate filenames exist.
pub fn build_prolly_dir(
    entries: &[DirEntryInput],
    sink: &impl ShardSink,
) -> Result<Hash256, FormatError> {
    let mut sorted = entries.to_vec();
    sorted.sort_by(|a, b| a.name.cmp(&b.name));
    for i in 1..sorted.len() {
        if sorted[i].name == sorted[i - 1].name {
            return Err(FormatError::UnsortedOrDuplicateEntry { index: i });
        }
    }

    build_prolly_sorted(&sorted, sink)
}

fn build_prolly_sorted(
    sorted: &[DirEntryInput],
    sink: &impl ShardSink,
) -> Result<Hash256, FormatError> {
    // Fast path: fits in one leaf shard (covers empty dirs and normal dirs <= 1024 entries & <= 256 KiB).
    let total_bytes: usize = DIR_HEADER_LEN
        + sorted
            .iter()
            .map(DirEntryInput::encoded_bytes_cost)
            .sum::<usize>();
    if sorted.len() <= MAX_LEAF_ENTRIES && total_bytes <= MAX_SHARD_BYTES {
        let (id, bytes) = DirShardBuilder::encode(false, sorted)?;
        sink.put_shard(id, bytes)?;
        return Ok(id);
    }

    // Build canonical leaf level.
    let leaf_ranges = split_prolly_chunks(sorted);
    let mut parents: Vec<DirEntryInput> = Vec::with_capacity(leaf_ranges.len());
    for (s, e) in leaf_ranges {
        let slice = &sorted[s..e];
        let (leaf_id, leaf_bytes) = DirShardBuilder::encode(false, slice)?;
        sink.put_shard(leaf_id, leaf_bytes)?;
        parents.push(DirEntryInput::radix_child(slice[0].name.clone(), leaf_id));
    }

    // Build internal levels recursively until one root shard fits.
    let mut level = 0usize;
    loop {
        level += 1;
        if level > MAX_ROUTING_DEPTH {
            return Err(FormatError::MaxDepthExceeded {
                max: MAX_ROUTING_DEPTH,
            });
        }
        let level_bytes: usize = DIR_HEADER_LEN
            + parents
                .iter()
                .map(DirEntryInput::encoded_bytes_cost)
                .sum::<usize>();
        if parents.len() <= MAX_LEAF_ENTRIES && level_bytes <= MAX_SHARD_BYTES {
            let (root_id, root_bytes) = DirShardBuilder::encode(true, &parents)?;
            sink.put_shard(root_id, root_bytes)?;
            return Ok(root_id);
        }

        let internal_ranges = split_prolly_chunks(&parents);
        let mut next_parents: Vec<DirEntryInput> = Vec::with_capacity(internal_ranges.len());
        for (s, e) in internal_ranges {
            let slice = &parents[s..e];
            let (node_id, node_bytes) = DirShardBuilder::encode(true, slice)?;
            sink.put_shard(node_id, node_bytes)?;
            next_parents.push(DirEntryInput::radix_child(slice[0].name.clone(), node_id));
        }
        parents = next_parents;
    }
}

/// Safe multi-level Prolly directory lookup (zero underflow on negative lookups before first key).
///
/// Returns `Ok(Some((leaf_shard, entry_index)))` on hit, `Ok(None)` on `ENOENT`.
pub fn lookup_prolly_dir(
    root_id: Hash256,
    name: &[u8],
    loader: &impl ShardLoader,
) -> Result<Option<(Arc<ValidatedShard>, usize)>, FormatError> {
    let mut cur = loader.get_shard(root_id)?;
    let mut depth = 0usize;

    while cur.is_radix_internal() {
        depth += 1;
        if depth > MAX_ROUTING_DEPTH {
            return Err(FormatError::MaxDepthExceeded {
                max: MAX_ROUTING_DEPTH,
            });
        }
        let idx = cur.partition_point_le(name);
        if idx == 0 {
            // `name` sorts strictly before the first child's minimum key.
            return Ok(None);
        }
        let child_entry = cur.entry(idx - 1);
        let next_bound = cur.get_entry(idx).map(|e| e.name.to_vec());
        let expected_min = child_entry.name.to_vec();
        let child = loader.get_shard(child_entry.target_id)?;
        child.verify_child_bounds(&expected_min, next_bound.as_deref())?;
        cur = child;
    }

    Ok(cur.binary_search_index(name).map(|i| (cur, i)))
}

/// Check whether a trailing chunk `last_slice` produced by `split_prolly_chunks`
/// provably ends with a canonical chunk boundary right before `next_entry`.
fn chunk_aligns_before_next(last_slice: &[DirEntryInput], next_entry: &DirEntryInput) -> bool {
    if last_slice.is_empty() {
        return true;
    }
    if last_slice.len() >= MIN_LEAF_ENTRIES && is_prolly_boundary(&last_slice.last().unwrap().name)
    {
        return true;
    }
    if last_slice.len() >= MAX_LEAF_ENTRIES {
        return true;
    }
    let slice_bytes: usize = DIR_HEADER_LEN
        + last_slice
            .iter()
            .map(DirEntryInput::encoded_bytes_cost)
            .sum::<usize>();
    slice_bytes + next_entry.encoded_bytes_cost() > MAX_SHARD_BYTES
}

/// Edit-local update of a Prolly directory: applies `edits` (`Some(entry)` = upsert, `None` = delete)
/// while preserving untouched leaves and producing the **exact canonical root** as a full rebuild.
///
/// For small directories (single leaf), updates in place; for multi-level Prolly trees,
/// rechunks touched spans and expands rightward across non-boundary capacity splits until
/// the chunk boundary realigns with an untouched leaf boundary (or the end of the directory).
pub fn update_prolly_dir(
    root_id: Hash256,
    edits: &[(Vec<u8>, Option<DirEntryInput>)],
    loader: &impl ShardLoader,
    sink: &impl ShardSink,
) -> Result<Hash256, FormatError> {
    if edits.is_empty() {
        return Ok(root_id);
    }

    let root = loader.get_shard(root_id)?;
    if !root.is_radix_internal() {
        let mut map: BTreeMap<Vec<u8>, DirEntryInput> = root
            .iter()
            .map(|e| (e.name.to_vec(), e.to_input()))
            .collect();
        for (k, v) in edits {
            match v {
                Some(entry) => {
                    map.insert(k.clone(), entry.clone());
                }
                None => {
                    map.remove(k);
                }
            }
        }
        let sorted: Vec<DirEntryInput> = map.into_values().collect();
        return build_prolly_sorted(&sorted, sink);
    }

    // Collect existing leaf descriptors `(min_key, shard_id)` by descending only internal nodes.
    let mut leaves: Vec<(Vec<u8>, Hash256)> = Vec::new();
    collect_leaf_refs(&root, loader, 0, &mut leaves)?;

    // Determine which leaf indices are touched by any edit (plus immediate left/right neighbor
    // so byte-capacity splits and Prolly split boundaries re-converge canonically).
    let mut dirty_leaf = vec![false; leaves.len()];
    for (key, _) in edits {
        let pos = leaves.partition_point(|(min_k, _)| min_k.as_slice() <= key.as_slice());
        let target = pos.saturating_sub(1).min(leaves.len() - 1);
        dirty_leaf[target] = true;
        if target > 0 {
            dirty_leaf[target - 1] = true;
        }
        if target + 1 < leaves.len() {
            dirty_leaf[target + 1] = true;
        }
    }

    // Build edit map for fast range application.
    let mut edit_map: BTreeMap<&[u8], &Option<DirEntryInput>> = BTreeMap::new();
    for (k, v) in edits {
        edit_map.insert(k.as_slice(), v);
    }

    // Walk contiguous spans: untouched leaves are reused verbatim (zero decode/re-encode!);
    // dirty spans are merged with edits and re-chunked canonically, expanding rightward
    // across capacity-split runs until the new boundary aligns with an untouched leaf.
    let mut new_leaf_entries: Vec<DirEntryInput> = Vec::with_capacity(leaves.len());
    let mut i = 0usize;
    while i < leaves.len() {
        if !dirty_leaf[i] {
            new_leaf_entries.push(DirEntryInput::radix_child(
                leaves[i].0.clone(),
                leaves[i].1,
            ));
            i += 1;
            continue;
        }

        let span_start = i;
        while i < leaves.len() && dirty_leaf[i] {
            i += 1;
        }
        let mut span_end = i;

        let span_min: Option<&[u8]> = if span_start == 0 {
            None
        } else {
            Some(leaves[span_start].0.as_slice())
        };
        let mut applied_max: Option<&[u8]> = if span_end < leaves.len() {
            Some(leaves[span_end].0.as_slice())
        } else {
            None
        };

        let mut merged: BTreeMap<Vec<u8>, DirEntryInput> = BTreeMap::new();
        for &(_, leaf_id) in &leaves[span_start..span_end] {
            let leaf = loader.get_shard(leaf_id)?;
            for e in leaf.iter() {
                merged.insert(e.name.to_vec(), e.to_input());
            }
        }
        for (&k, &v) in &edit_map {
            let in_lower = span_min.is_none_or(|lo| k >= lo);
            let in_upper = applied_max.is_none_or(|hi| k < hi);
            if in_lower && in_upper {
                match v {
                    Some(entry) => {
                        merged.insert(k.to_vec(), entry.clone());
                    }
                    None => {
                        merged.remove(k);
                    }
                }
            }
        }

        let mut tail: Vec<DirEntryInput> = merged.into_values().collect();
        let mut emitted_any_in_span = false;

        loop {
            if span_end == leaves.len() {
                // If the entire directory was covered in a single span, delegate directly so
                // single-leaf collapse matches `build_prolly_sorted`.
                if span_start == 0 && !emitted_any_in_span {
                    return build_prolly_sorted(&tail, sink);
                }
                let ranges = split_prolly_chunks(&tail);
                for (s, e) in ranges {
                    let slice = &tail[s..e];
                    let (leaf_id, leaf_bytes) = DirShardBuilder::encode(false, slice)?;
                    sink.put_shard(leaf_id, leaf_bytes)?;
                    new_leaf_entries
                        .push(DirEntryInput::radix_child(slice[0].name.clone(), leaf_id));
                }
                break;
            }

            let ranges = split_prolly_chunks(&tail);
            if ranges.len() > 1 {
                for &(s, e) in &ranges[..ranges.len() - 1] {
                    let slice = &tail[s..e];
                    let (leaf_id, leaf_bytes) = DirShardBuilder::encode(false, slice)?;
                    sink.put_shard(leaf_id, leaf_bytes)?;
                    new_leaf_entries
                        .push(DirEntryInput::radix_child(slice[0].name.clone(), leaf_id));
                    emitted_any_in_span = true;
                }
                let (last_s, _) = *ranges.last().unwrap();
                tail = tail.split_off(last_s);
            }

            let next_leaf = loader.get_shard(leaves[span_end].1)?;
            let can_stop = !dirty_leaf[span_end] && {
                let next_first = next_leaf.entry(0).to_input();
                chunk_aligns_before_next(&tail, &next_first)
            };

            if can_stop {
                if !tail.is_empty() {
                    let (leaf_id, leaf_bytes) = DirShardBuilder::encode(false, &tail)?;
                    sink.put_shard(leaf_id, leaf_bytes)?;
                    new_leaf_entries
                        .push(DirEntryInput::radix_child(tail[0].name.clone(), leaf_id));
                }
                break;
            }

            let prev_max = applied_max;
            span_end += 1;
            applied_max = if span_end < leaves.len() {
                Some(leaves[span_end].0.as_slice())
            } else {
                None
            };

            let mut ext: BTreeMap<Vec<u8>, DirEntryInput> = next_leaf
                .iter()
                .map(|e| (e.name.to_vec(), e.to_input()))
                .collect();
            for (&k, &v) in &edit_map {
                let in_lower = prev_max.is_none_or(|lo| k >= lo);
                let in_upper = applied_max.is_none_or(|hi| k < hi);
                if in_lower && in_upper {
                    match v {
                        Some(entry) => {
                            ext.insert(k.to_vec(), entry.clone());
                        }
                        None => {
                            ext.remove(k);
                        }
                    }
                }
            }
            tail.extend(ext.into_values());
        }

        i = span_end;
    }

    // If all leaves disappeared or collapsed to 1 leaf, return that leaf directly.
    if new_leaf_entries.is_empty() {
        let (id, bytes) = DirShardBuilder::encode(false, &[])?;
        sink.put_shard(id, bytes)?;
        return Ok(id);
    }
    if new_leaf_entries.len() == 1 {
        return Ok(new_leaf_entries[0].target_id);
    }

    // If deletions shrank a multi-leaf directory so all entries fit in a single canonical leaf,
    // collapse to a single leaf shard matching `build_prolly_sorted`. At most
    // `MAX_LEAF_ENTRIES / MIN_LEAF_ENTRIES + 1` leaves can ever fit in one leaf.
    if new_leaf_entries.len() <= (MAX_LEAF_ENTRIES / MIN_LEAF_ENTRIES) + 1 {
        let mut total_count = 0usize;
        let mut total_bytes = DIR_HEADER_LEN;
        let mut loaded = Vec::with_capacity(new_leaf_entries.len());
        let mut fits = true;
        for le in &new_leaf_entries {
            let leaf = loader.get_shard(le.target_id)?;
            total_count += leaf.entry_count();
            if total_count > MAX_LEAF_ENTRIES {
                fits = false;
                break;
            }
            for e in leaf.iter() {
                total_bytes += e.to_input().encoded_bytes_cost();
            }
            if total_bytes > MAX_SHARD_BYTES {
                fits = false;
                break;
            }
            loaded.push(leaf);
        }
        if fits {
            let mut all_entries = Vec::with_capacity(total_count);
            for leaf in loaded {
                for e in leaf.iter() {
                    all_entries.push(e.to_input());
                }
            }
            let (id, bytes) = DirShardBuilder::encode(false, &all_entries)?;
            sink.put_shard(id, bytes)?;
            return Ok(id);
        }
    }

    // Rebuild internal routing levels from `new_leaf_entries`.
    let mut parents = new_leaf_entries;
    let mut level = 0usize;
    loop {
        level += 1;
        if level > MAX_ROUTING_DEPTH {
            return Err(FormatError::MaxDepthExceeded {
                max: MAX_ROUTING_DEPTH,
            });
        }
        let level_bytes: usize = DIR_HEADER_LEN
            + parents
                .iter()
                .map(DirEntryInput::encoded_bytes_cost)
                .sum::<usize>();
        if parents.len() <= MAX_LEAF_ENTRIES && level_bytes <= MAX_SHARD_BYTES {
            let (root_id, root_bytes) = DirShardBuilder::encode(true, &parents)?;
            sink.put_shard(root_id, root_bytes)?;
            return Ok(root_id);
        }
        let ranges = split_prolly_chunks(&parents);
        let mut next_parents = Vec::with_capacity(ranges.len());
        for (s, e) in ranges {
            let slice = &parents[s..e];
            let (node_id, node_bytes) = DirShardBuilder::encode(true, slice)?;
            sink.put_shard(node_id, node_bytes)?;
            next_parents.push(DirEntryInput::radix_child(slice[0].name.clone(), node_id));
        }
        parents = next_parents;
    }
}

fn collect_leaf_refs(
    node: &ValidatedShard,
    loader: &impl ShardLoader,
    depth: usize,
    out: &mut Vec<(Vec<u8>, Hash256)>,
) -> Result<(), FormatError> {
    if depth > MAX_ROUTING_DEPTH {
        return Err(FormatError::MaxDepthExceeded {
            max: MAX_ROUTING_DEPTH,
        });
    }
    for i in 0..node.entry_count() {
        let e = node.entry(i);
        let next_bound = node.get_entry(i + 1).map(|n| n.name);
        let child = loader.get_shard(e.target_id)?;
        child.verify_child_bounds(e.name, next_bound)?;
        if child.is_radix_internal() {
            collect_leaf_refs(&child, loader, depth + 1, out)?;
        } else {
            out.push((e.name.to_vec(), e.target_id));
        }
    }
    Ok(())
}

/// Streaming cursor over all leaf entries of a (potentially multi-level) Prolly directory
/// without materializing all entries into a single Vec.
pub struct ProllyCursor {
    /// Stack of `(shard, next_entry_index)` from root to current leaf.
    stack: Vec<(Arc<ValidatedShard>, usize)>,
}

impl ProllyCursor {
    pub fn new(root_id: Hash256, loader: &impl ShardLoader) -> Result<Self, FormatError> {
        let root = loader.get_shard(root_id)?;
        Ok(Self {
            stack: vec![(root, 0)],
        })
    }

    /// Advance to the next leaf entry, loading child shards on demand.
    pub fn next_entry(
        &mut self,
        loader: &impl ShardLoader,
    ) -> Result<Option<(Arc<ValidatedShard>, usize)>, FormatError> {
        loop {
            let depth = self.stack.len();
            let Some((shard, idx)) = self.stack.last_mut() else {
                return Ok(None);
            };
            if *idx >= shard.entry_count() {
                self.stack.pop();
                continue;
            }
            let cur_idx = *idx;
            *idx += 1;

            if shard.is_radix_internal() {
                if depth >= MAX_ROUTING_DEPTH {
                    return Err(FormatError::MaxDepthExceeded {
                        max: MAX_ROUTING_DEPTH,
                    });
                }
                let e = shard.entry(cur_idx);
                let next_bound = shard.get_entry(cur_idx + 1).map(|n| n.name.to_vec());
                let expected_min = e.name.to_vec();
                let child = loader.get_shard(e.target_id)?;
                child.verify_child_bounds(&expected_min, next_bound.as_deref())?;
                self.stack.push((child, 0));
            } else {
                return Ok(Some((Arc::clone(shard), cur_idx)));
            }
        }
    }
}
