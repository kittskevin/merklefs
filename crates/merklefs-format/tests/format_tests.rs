use std::cell::RefCell;
use std::collections::HashMap;
use std::sync::Arc;

use merklefs_format::*;

#[derive(Default)]
struct MemStore {
    shards: RefCell<HashMap<Hash256, Arc<ValidatedShard>>>,
    writes: RefCell<usize>,
}

impl ShardSink for MemStore {
    fn put_shard(&self, id: Hash256, bytes: Vec<u8>) -> Result<(), FormatError> {
        let validated = ValidatedShard::parse(Arc::from(bytes), Some(id))?;
        self.shards.borrow_mut().insert(id, Arc::new(validated));
        *self.writes.borrow_mut() += 1;
        Ok(())
    }
}

impl ShardLoader for MemStore {
    fn get_shard(&self, id: Hash256) -> Result<Arc<ValidatedShard>, FormatError> {
        self.shards
            .borrow()
            .get(&id)
            .cloned()
            .ok_or(FormatError::MissingShard(id))
    }
}

#[test]
fn roundtrip_all_entry_kinds_and_non_utf8_names() {
    let store = MemStore::default();
    let child_dir = build_prolly_dir(&[], &store).unwrap();
    let blob_id = hash_blob(b"large-blob-placeholder");
    let (ext_id, _) =
        ExtentShardBuilder::encode(32 * 1024 * 1024, DEFAULT_CHUNK_SIZE, &[blob_id; 8]).unwrap();

    let entries = vec![
        DirEntryInput::file_inline(b"a_inline.txt".to_vec(), 0o644, 100, b"hello world".to_vec()),
        DirEntryInput::file_blob(b"b_blob.bin".to_vec(), 0o755, 65_536, 200, blob_id),
        DirEntryInput::file_chunked(
            b"c_huge.dat".to_vec(),
            0o644,
            32 * 1024 * 1024,
            300,
            ext_id,
        ),
        DirEntryInput::dir(b"d_sub".to_vec(), 0o755, 400, child_dir),
        DirEntryInput::symlink(b"e_link".to_vec(), 500, b"../target".to_vec()),
        // Non-UTF-8 raw Linux filename
        DirEntryInput::file_inline(vec![0xff, 0xfe, b'_', b'r', b'a', b'w'], 0o600, 600, b"x".to_vec()),
    ];

    let root = build_prolly_dir(&entries, &store).unwrap();
    for expected in &entries {
        let (leaf, idx) = lookup_prolly_dir(root, &expected.name, &store)
            .unwrap()
            .expect("entry must exist");
        let got = leaf.entry(idx);
        assert_eq!(got.name, expected.name.as_slice());
        assert_eq!(got.kind, expected.kind);
        assert_eq!(got.flags, expected.flags);
        assert_eq!(got.mode, expected.mode);
        assert_eq!(got.size, expected.size);
        assert_eq!(got.mtime_ns, expected.mtime_ns);
        assert_eq!(got.target_id, expected.target_id);
        assert_eq!(got.inline_data, expected.inline_data.as_deref());
    }
    assert!(lookup_prolly_dir(root, b"\x00", &store).unwrap().is_none());
    assert!(lookup_prolly_dir(root, b"000_before_all", &store)
        .unwrap()
        .is_none());
}

#[test]
fn prolly_50k_entries_multilevel_lookup_cursor_and_negative_before_first_key() {
    let store = MemStore::default();
    let count = 50_000usize;
    let mut entries = Vec::with_capacity(count);
    for i in 0..count {
        // Long names (~120 bytes) to force multi-level internal routing under MAX_SHARD_BYTES.
        let name = format!("dir_entry_{i:06}_{:0<100}", "x").into_bytes();
        let cid = hash_blob(&i.to_le_bytes());
        entries.push(DirEntryInput::file_blob(name, 0o644, 8192, i as i64, cid));
    }

    let root_id = build_prolly_dir(&entries, &store).unwrap();
    let root = store.get_shard(root_id).unwrap();
    assert!(root.is_radix_internal(), "50k entries must split into Prolly tree");

    // Negative lookup strictly before the very first key must NOT underflow!
    assert!(lookup_prolly_dir(root_id, b"000_before_first", &store)
        .unwrap()
        .is_none());
    assert!(lookup_prolly_dir(root_id, b"zzz_after_last", &store)
        .unwrap()
        .is_none());
    assert!(
        lookup_prolly_dir(root_id, b"dir_entry_025000_missing", &store)
            .unwrap()
            .is_none()
    );

    // Spot-check lookups across the entire range.
    for i in (0..count).step_by(337) {
        let (leaf, idx) = lookup_prolly_dir(root_id, &entries[i].name, &store)
            .unwrap()
            .expect("key must be found");
        assert_eq!(leaf.entry(idx).name, entries[i].name.as_slice());
        assert_eq!(leaf.entry(idx).target_id, entries[i].target_id);
    }

    // Streaming ProllyCursor must visit every entry in exact ascending order.
    let mut cursor = ProllyCursor::new(root_id, &store).unwrap();
    let mut seen = 0usize;
    while let Some((leaf, idx)) = cursor.next_entry(&store).unwrap() {
        assert_eq!(leaf.entry(idx).name, entries[seen].name.as_slice());
        seen += 1;
    }
    assert_eq!(seen, count);
}

#[test]
fn prolly_edit_local_update_matches_full_rebuild_and_is_logarithmic() {
    let store = MemStore::default();
    let count = 10_000usize;
    let mut entries: Vec<DirEntryInput> = (0..count)
        .map(|i| {
            let name = format!("file_{i:06}.rs").into_bytes();
            DirEntryInput::file_blob(name, 0o644, 1024, 1, hash_blob(&i.to_le_bytes()))
        })
        .collect();

    let root_v1 = build_prolly_dir(&entries, &store).unwrap();
    let shards_v1 = *store.writes.borrow();

    // Insert 1 file at the very beginning (worst case for fixed-stride splitting!).
    let new_first = DirEntryInput::file_inline(
        b"000000_very_first.rs".to_vec(),
        0o644,
        2,
        b"fn main() {}".to_vec(),
    );
    let root_v2_inc = update_prolly_dir(
        root_v1,
        &[(new_first.name.clone(), Some(new_first.clone()))],
        &store,
        &store,
    )
    .unwrap();
    let delta_writes = *store.writes.borrow() - shards_v1;
    assert!(
        delta_writes <= 6,
        "Prolly insert at index 0 should touch O(1) leaves + root, touched {delta_writes} (v1 had {shards_v1})"
    );

    // Build the exact same final set from scratch -> must produce IDENTICAL canonical root_shard_id!
    entries.push(new_first);
    let fresh_store = MemStore::default();
    let root_v2_full = build_prolly_dir(&entries, &fresh_store).unwrap();
    assert_eq!(
        root_v2_inc, root_v2_full,
        "incremental Prolly update must produce identical canonical root as full rebuild"
    );
}

#[test]
fn validator_rejects_corrupt_and_non_canonical_dir_shards() {
    let valid_entries = vec![
        DirEntryInput::file_inline(b"alpha".to_vec(), 0o644, 1, b"abc".to_vec()),
        DirEntryInput::file_blob(b"beta".to_vec(), 0o644, 8192, 2, hash_blob(b"beta")),
    ];
    let (id, bytes) = DirShardBuilder::encode(false, &valid_entries).unwrap();
    assert!(ValidatedShard::parse(Arc::from(bytes.clone()), Some(id)).is_ok());

    // 1. Too short
    assert!(matches!(
        ValidatedShard::parse(Arc::from(vec![0u8; 16]), None),
        Err(FormatError::TooShort { .. })
    ));

    // 2. Bad magic
    let mut bad = bytes.clone();
    bad[0] = b'X';
    assert!(matches!(
        ValidatedShard::parse(Arc::from(bad), None),
        Err(FormatError::InvalidMagic { .. })
    ));

    // 3. Unsupported version
    let mut bad = bytes.clone();
    bad[4..6].copy_from_slice(&2u16.to_le_bytes());
    assert!(matches!(
        ValidatedShard::parse(Arc::from(bad), None),
        Err(FormatError::UnsupportedVersion(2))
    ));

    // 4. Unknown header flags
    let mut bad = bytes.clone();
    bad[6..8].copy_from_slice(&0x0004u16.to_le_bytes());
    assert!(matches!(
        ValidatedShard::parse(Arc::from(bad), None),
        Err(FormatError::UnknownFlags(_))
    ));

    // 5. Non-zero reserved byte
    let mut bad = bytes.clone();
    bad[63] = 1;
    assert!(matches!(
        ValidatedShard::parse(Arc::from(bad), None),
        Err(FormatError::NonZeroReserved)
    ));

    // 6. CRC mismatch
    let mut bad = bytes.clone();
    bad[36] ^= 0xFF;
    assert!(matches!(
        ValidatedShard::parse(Arc::from(bad), None),
        Err(FormatError::CrcMismatch { .. })
    ));

    // 7. BLAKE3 digest mismatch (valid shard, wrong expected_id)
    assert!(matches!(
        ValidatedShard::parse(Arc::from(bytes.clone()), Some(Hash256::ZERO)),
        Err(FormatError::DigestMismatch { .. })
    ));

    // 8. Tampered inline payload with recomputed CRC must still fail inline BLAKE3 check!
    let mut bad = bytes.clone();
    let last = bad.len() - 1;
    bad[last] ^= 0x01;
    let crc = {
        let c = crc32c::crc32c(&bad[..36]);
        let c = crc32c::crc32c_append(c, &[0u8; 4]);
        crc32c::crc32c_append(c, &bad[40..])
    };
    bad[36..40].copy_from_slice(&crc.to_le_bytes());
    assert!(matches!(
        ValidatedShard::parse(Arc::from(bad), None),
        Err(FormatError::InvalidEntry { index: 0, .. })
    ));

    // 9. Illegal filenames ('.', '..', '/', NUL)
    for illegal in [b".".as_slice(), b"..", b"a/b", b"a\0b", b""] {
        let res = DirShardBuilder::encode(
            false,
            &[DirEntryInput::file_blob(
                illegal.to_vec(),
                0o644,
                1,
                1,
                hash_blob(b"x"),
            )],
        );
        assert!(res.is_err(), "expected error for illegal name {:?}", illegal);
    }

    // 10. Unsorted / duplicate entries
    let dup = vec![
        DirEntryInput::file_blob(b"same".to_vec(), 0o644, 1, 1, hash_blob(b"1")),
        DirEntryInput::file_blob(b"same".to_vec(), 0o644, 1, 1, hash_blob(b"2")),
    ];
    assert!(matches!(
        DirShardBuilder::encode(false, &dup),
        Err(FormatError::UnsortedOrDuplicateEntry { index: 1 })
    ));
}

#[test]
fn extent_shard_roundtrip_holes_and_validator() {
    let cs = DEFAULT_CHUNK_SIZE; // 4 MiB
    let file_size = (cs as u64) * 3 + 12345; // 4 chunks, final chunk unpadded (12345 B)
    let c0 = hash_blob(b"chunk0");
    let c1 = Hash256::ZERO; // sparse hole
    let c2 = hash_blob(b"chunk2");
    let c3 = hash_blob(b"chunk3-short");

    let (id, bytes) = ExtentShardBuilder::encode(file_size, cs, &[c0, c1, c2, c3]).unwrap();
    let ext = ValidatedExtent::parse(Arc::from(bytes.clone()), Some(id), Some(file_size)).unwrap();
    assert_eq!(ext.chunk_count(), 4);
    assert_eq!(ext.chunk_id(0), c0);
    assert!(ext.chunk_id(1).is_zero());
    assert_eq!(ext.chunk_len(0), cs);
    assert_eq!(ext.chunk_len(3), 12345);
    assert_eq!(
        ext.chunk_index_for_offset((cs as u64) * 3 + 100),
        Some((3, 100))
    );
    assert_eq!(ext.chunk_index_for_offset(file_size), None);

    // Wrong expected_file_size rejected
    assert!(matches!(
        ValidatedExtent::parse(Arc::from(bytes.clone()), Some(id), Some(file_size + 1)),
        Err(FormatError::FileSizeMismatch { .. })
    ));
    // Non-power-of-two chunk size rejected
    assert!(ExtentShardBuilder::encode(100_000, 100_000, &[c0]).is_err());
    // Wrong chunk_count rejected
    assert!(ExtentShardBuilder::encode(file_size, cs, &[c0, c1, c2]).is_err());
}

#[test]
fn update_prolly_dir_reconverges_canonically_across_consecutive_capacity_split_leaves() {
    let is_boundary = |name: &[u8]| -> bool {
        let h = blake3::hash(name);
        let v = u32::from_le_bytes(h.as_bytes()[0..4].try_into().unwrap());
        (v & prolly::PROLLY_SPLIT_MASK) == 0
    };

    // Generate > 4 * MAX_LEAF_ENTRIES sorted entries where NO key triggers `is_prolly_boundary`,
    // forcing 5 consecutive hard-capacity-split leaves.
    let target_count = MAX_LEAF_ENTRIES * 4 + 200;
    let mut entries: Vec<DirEntryInput> = Vec::with_capacity(target_count);
    let mut seq = 1u32;
    while entries.len() < target_count {
        let name = format!("k_{seq:06}.txt").into_bytes();
        seq += 1;
        if !is_boundary(&name) {
            entries.push(DirEntryInput::file_inline(name, 0o644, 1, b"v".to_vec()));
        }
    }

    let store = MemStore::default();
    let root0 = build_prolly_dir(&entries, &store).unwrap();
    let root0_shard = store.get_shard(root0).unwrap();
    assert!(root0_shard.is_radix_internal());
    assert_eq!(root0_shard.entry_count(), 5, "expected 5 consecutive capacity-split leaves");

    // 1. Insert a new non-boundary key into leaf 0 (before the very first entry):
    //    shifts EVERY subsequent capacity boundary across all 5 leaves!
    let mut insert_name = b"a_000000.txt".to_vec();
    let mut n = 0u32;
    while is_boundary(&insert_name) {
        n += 1;
        insert_name = format!("a_{n:06}.txt").into_bytes();
    }
    let insert_entry = DirEntryInput::file_inline(insert_name.clone(), 0o644, 2, b"new".to_vec());

    let updated_ins = update_prolly_dir(
        root0,
        &[(insert_name.clone(), Some(insert_entry.clone()))],
        &store,
        &store,
    )
    .unwrap();
    let mut expected_ins = entries.clone();
    expected_ins.insert(0, insert_entry);
    let canonical_ins = build_prolly_dir(&expected_ins, &store).unwrap();
    assert_eq!(
        updated_ins, canonical_ins,
        "insert in leaf 0 across consecutive capacity-split leaves MUST match build_prolly_dir"
    );

    // 2. Delete a key from leaf 0 via `update_prolly_dir`:
    //    pulls 1 entry left across EVERY subsequent capacity-split leaf!
    let del_key = expected_ins[5].name.clone();
    let updated_del = update_prolly_dir(
        updated_ins,
        &[(del_key.clone(), None)],
        &store,
        &store,
    )
    .unwrap();
    expected_ins.remove(5);
    let canonical_del = build_prolly_dir(&expected_ins, &store).unwrap();
    assert_eq!(
        updated_del, canonical_del,
        "delete in leaf 0 across consecutive capacity-split leaves MUST match build_prolly_dir"
    );

    // 3. Delete enough entries so the entire directory shrinks back to <= MAX_LEAF_ENTRIES:
    //    must collapse cleanly to the exact canonical single-leaf root of `build_prolly_dir`.
    let deletes: Vec<(Vec<u8>, Option<DirEntryInput>)> = expected_ins[..expected_ins.len() - 500]
        .iter()
        .map(|e| (e.name.clone(), None))
        .collect();
    let updated_collapse = update_prolly_dir(updated_del, &deletes, &store, &store).unwrap();
    let remaining = &expected_ins[expected_ins.len() - 500..];
    let canonical_collapse = build_prolly_dir(remaining, &store).unwrap();
    assert_eq!(
        updated_collapse, canonical_collapse,
        "shrinking below MAX_LEAF_ENTRIES MUST collapse to canonical single-leaf root"
    );
}
