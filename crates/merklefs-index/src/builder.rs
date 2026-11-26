//! Deterministic `MKTG` v1 `TrigramIndexBuilder` over a `CasStore` + `DirShard` root.

use std::collections::HashMap;
use std::time::Instant;

use merklefs_cas::CasStore;
use merklefs_format::{Hash256, ENTRY_FLAG_CHUNKED, ENTRY_FLAG_INLINE};
use serde::{Deserialize, Serialize};

use crate::error::IndexError;
use crate::format::{
    read_tree_entry_bytes, sniff_merkle_file_is_binary, walk_merkle_files_metadata, DocInput,
    ValidatedTrigramIndex, BINARY_SNIFF_BYTES, DOC_FLAG_BINARY, DOC_FLAG_CHUNKED, DOC_FLAG_INLINE,
    DOC_FLAG_TOO_LARGE,
};
use crate::planner::extract_unique_trigrams_ascii_lower;

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct IndexBuildStats {
    pub target_shard_id: String,
    pub index_blob_id: String,
    pub doc_count: u32,
    pub indexed_docs: u32,
    pub binary_docs: u32,
    pub too_large_docs: u32,
    pub trigram_count: u32,
    pub index_bytes: usize,
    pub build_ms: u64,
}

/// Build and atomically persist a canonical `MKTG` v1 trigram index for `target_shard_id`.
///
/// - Recursively walks `ProllyCursor` + `EntryKind::Dir` in deterministic sorted path order.
/// - Sniffs the first 8 KiB for NUL (`0x00`) EVEN on files `> max_indexed_file_bytes` and
///   chunked `ExtentShard`s, so large binaries are tagged `DOC_FLAG_BINARY` and skipped on grep.
/// - Non-binary files `<= max_indexed_file_bytes` have all unique ASCII-lowercased trigrams indexed.
pub fn build_trigram_index(
    cas: &CasStore,
    target_shard_id: Hash256,
    max_indexed_file_bytes: u32,
) -> Result<(ValidatedTrigramIndex, IndexBuildStats), IndexError> {
    let t0 = Instant::now();
    let entries = walk_merkle_files_metadata(cas, target_shard_id, true)?;

    let mut docs: Vec<DocInput> = Vec::with_capacity(entries.len());
    let mut postings_map: HashMap<[u8; 3], Vec<u32>> = HashMap::new();
    let mut indexed_docs = 0u32;
    let mut binary_docs = 0u32;
    let mut too_large_docs = 0u32;

    for (idx, entry) in entries.into_iter().enumerate() {
        let doc_id = idx as u32;
        let mut flags = 0u8;
        if (entry.entry_flags & ENTRY_FLAG_INLINE) != 0 {
            flags |= DOC_FLAG_INLINE;
        }
        if (entry.entry_flags & ENTRY_FLAG_CHUNKED) != 0 {
            flags |= DOC_FLAG_CHUNKED;
        }

        if entry.size > max_indexed_file_bytes as u64 {
            // Always sniff the first 8 KiB even for large/chunked files!
            if sniff_merkle_file_is_binary(cas, &entry)? {
                flags |= DOC_FLAG_BINARY;
                binary_docs += 1;
            } else {
                flags |= DOC_FLAG_TOO_LARGE;
                too_large_docs += 1;
            }
        } else {
            let (bytes, _trunc, _blobs, _bbytes) =
                read_tree_entry_bytes(cas, &entry, max_indexed_file_bytes as usize)?;
            let sniff_len = bytes.len().min(BINARY_SNIFF_BYTES);
            if bytes[..sniff_len].contains(&0) {
                flags |= DOC_FLAG_BINARY;
                binary_docs += 1;
            } else {
                indexed_docs += 1;
                for tg in extract_unique_trigrams_ascii_lower(&bytes) {
                    postings_map.entry(tg).or_default().push(doc_id);
                }
            }
        }

        docs.push(DocInput {
            target_id: entry.target_id,
            file_size: entry.size,
            doc_flags: flags,
            rel_path: entry.rel_path,
        });
    }

    let mut postings: Vec<([u8; 3], Vec<u32>)> = postings_map.into_iter().collect();
    postings.sort_unstable_by(|a, b| a.0.cmp(&b.0));

    let raw = ValidatedTrigramIndex::encode(
        target_shard_id,
        max_indexed_file_bytes,
        &docs,
        &postings,
    )?;
    let index_bytes = raw.len();
    let index_blob_id = cas.put_trigram_index_local(target_shard_id, &raw)?;
    let validated = ValidatedTrigramIndex::parse_and_validate(raw, Some(target_shard_id))?;

    let stats = IndexBuildStats {
        target_shard_id: target_shard_id.to_hex(),
        index_blob_id: index_blob_id.to_hex(),
        doc_count: validated.doc_count(),
        indexed_docs,
        binary_docs,
        too_large_docs,
        trigram_count: validated.trigram_count(),
        index_bytes,
        build_ms: t0.elapsed().as_millis() as u64,
    };

    Ok((validated, stats))
}
