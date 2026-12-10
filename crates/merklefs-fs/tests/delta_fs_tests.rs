use std::collections::BTreeMap;
use std::fs;
use std::io::Write;
use std::path::PathBuf;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Barrier, Mutex};
use std::thread;
use std::time::{SystemTime, UNIX_EPOCH};

use merklefs_cas::{CasConfig, CasError, CasStore, MetaKind, NoopFetcher, ObjectFetcher, StagingWriter};
use merklefs_delta::ROOT_INO;
use merklefs_format::{
    build_prolly_dir, lookup_prolly_dir, DirEntryInput, ExtentShardBuilder, Hash256,
    DEFAULT_CHUNK_SIZE, ENTRY_FLAG_CHUNKED,
};
use merklefs_fs::snapshot::materialize_snapshot;
use merklefs_fs::*;

fn temp_dir(tag: &str) -> PathBuf {
    let ns = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap()
        .as_nanos();
    let p = std::env::temp_dir().join(format!(
        "merklefs-fs-test-{tag}-{}-{ns}",
        std::process::id()
    ));
    fs::create_dir_all(&p).unwrap();
    p
}

fn setup_cas(root: &PathBuf) -> Arc<CasStore> {
    CasStore::open(CasConfig::new(root.join("cas")), Arc::new(NoopFetcher)).unwrap()
}

#[test]
fn ingest_mount_cow_stable_ino_and_snapshot_remount() {
    let tmp = temp_dir("ingest-cow");
    let src = tmp.join("src");
    fs::create_dir_all(src.join("sub")).unwrap();
    fs::write(src.join("tiny.txt"), b"inline payload").unwrap();
    let big_bytes = vec![0x42u8; 32 * 1024];
    fs::write(src.join("big.bin"), &big_bytes).unwrap();
    fs::write(src.join("sub/nested.txt"), b"nested-v1").unwrap();
    std::os::unix::fs::symlink("../tiny.txt", src.join("sub/link")).unwrap();

    let cas = setup_cas(&tmp);
    let report = ingest_dir(&cas, &src).unwrap();
    assert_eq!(report.files_inline, 2);
    assert_eq!(report.files_blob, 1);
    assert_eq!(report.symlinks, 1);

    let mnt = MountInstance::new(
        MountConfig {
            mount_id: "m1".into(),
            root_shard_id: report.root_shard_id,
            scratch_root: tmp.join("scratch"),
            read_only: false,
        },
        Arc::clone(&cas),
    )
    .unwrap();

    // Verify reads & symlink
    let (tiny_ino, _) = mnt.lookup(ROOT_INO, b"tiny.txt").unwrap();
    assert_eq!(mnt.read(tiny_ino, 0, 100).unwrap(), b"inline payload");
    let (big_ino, _) = mnt.lookup(ROOT_INO, b"big.bin").unwrap();
    assert_eq!(mnt.read(big_ino, 0, big_bytes.len()).unwrap(), big_bytes);
    let (sub_ino, _) = mnt.lookup(ROOT_INO, b"sub").unwrap();
    let (link_ino, _) = mnt.lookup(sub_ino, b"link").unwrap();
    assert_eq!(mnt.readlink(link_ino).unwrap(), b"../tiny.txt");

    // CoW write to existing base file + create new file -> st_ino MUST stay identical before & after SNAPSHOT/ADVANCE_BASE!
    mnt.write(big_ino, 10, b"MODIFIED").unwrap();
    assert_eq!(mnt.lookup(ROOT_INO, b"big.bin").unwrap().0, big_ino);

    let (created_ino, _) = mnt.create(sub_ino, b"added.txt", 0o644).unwrap();
    mnt.write(created_ino, 0, b"brand-new").unwrap();

    let snap = mnt.snapshot(Some("turn1")).unwrap();
    assert_ne!(snap.new_root_shard_id, report.root_shard_id);

    // Crucial P0 invariant: st_ino MUST NOT change after ADVANCE_BASE!
    assert_eq!(mnt.lookup(ROOT_INO, b"big.bin").unwrap().0, big_ino);
    assert_eq!(mnt.lookup(sub_ino, b"added.txt").unwrap().0, created_ino);
    assert_eq!(mnt.read(big_ino, 10, 8).unwrap(), b"MODIFIED");
    assert_eq!(mnt.read(created_ino, 0, 32).unwrap(), b"brand-new");

    // Mount a fresh clone from the snapshot root and verify persistence.
    let clone = MountInstance::new(
        MountConfig {
            mount_id: "m2-clone".into(),
            root_shard_id: snap.new_root_shard_id,
            scratch_root: tmp.join("scratch"),
            read_only: true,
        },
        Arc::clone(&cas),
    )
    .unwrap();
    let (c_big, _) = clone.lookup(ROOT_INO, b"big.bin").unwrap();
    assert_eq!(clone.read(c_big, 10, 8).unwrap(), b"MODIFIED");
    let (c_sub, _) = clone.lookup(ROOT_INO, b"sub").unwrap();
    let (c_add, _) = clone.lookup(c_sub, b"added.txt").unwrap();
    assert_eq!(clone.read(c_add, 0, 32).unwrap(), b"brand-new");

    let _ = fs::remove_dir_all(&tmp);
}

#[test]
fn post_seal_mutations_do_not_leak_into_snapshot_and_survive_advance_base() {
    let tmp = temp_dir("seal-isolation");
    let cas = setup_cas(&tmp);
    let root_v0 = build_prolly_dir(
        &[DirEntryInput::file_inline(
            b"file.txt".to_vec(),
            0o644,
            1,
            b"v0".to_vec(),
        )],
        cas.as_ref(),
    )
    .unwrap();

    let mnt = MountInstance::new(
        MountConfig {
            mount_id: "iso".into(),
            root_shard_id: root_v0,
            scratch_root: tmp.join("scratch"),
            read_only: false,
        },
        Arc::clone(&cas),
    )
    .unwrap();

    let (ino, _) = mnt.lookup(ROOT_INO, b"file.txt").unwrap();
    mnt.write(ino, 0, b"v1-pre-seal").unwrap();

    // Phase 1: seal snapshot
    let frozen = mnt.seal_snapshot().unwrap();

    // Concurrent live writes AFTER seal (before materialize & advance_base!)
    mnt.write(ino, 0, b"v2-post-seal-LIVE").unwrap();
    let (post_ino, _) = mnt.create(ROOT_INO, b"post_seal.txt", 0o644).unwrap();
    mnt.write(post_ino, 0, b"only-in-live").unwrap();

    // Phase 2 & 3: materialize frozen & commit ADVANCE_BASE
    let plan = materialize_snapshot(&cas, &frozen).unwrap();
    let snap_root = plan.new_base_root;
    assert!(mnt.advance_base(plan).unwrap());

    // Live mount MUST still see v2-post-seal-LIVE and post_seal.txt!
    assert_eq!(mnt.read(ino, 0, 64).unwrap(), b"v2-post-seal-LIVE");
    assert_eq!(mnt.read(post_ino, 0, 64).unwrap(), b"only-in-live");

    // Snapshot root MUST see strictly v1-pre-seal and MUST NOT see post_seal.txt!
    let snap_mnt = MountInstance::new(
        MountConfig {
            mount_id: "snap-check".into(),
            root_shard_id: snap_root,
            scratch_root: tmp.join("scratch"),
            read_only: true,
        },
        Arc::clone(&cas),
    )
    .unwrap();
    let (s_ino, _) = snap_mnt.lookup(ROOT_INO, b"file.txt").unwrap();
    assert_eq!(snap_mnt.read(s_ino, 0, 64).unwrap(), b"v1-pre-seal");
    assert!(matches!(
        snap_mnt.lookup(ROOT_INO, b"post_seal.txt"),
        Err(FsError::NotFound)
    ));

    let _ = fs::remove_dir_all(&tmp);
}

#[test]
fn open_unlinked_orphan_never_resurrects_or_overwrites_recreated_name() {
    let tmp = temp_dir("orphan");
    let cas = setup_cas(&tmp);
    let root = build_prolly_dir(
        &[DirEntryInput::file_inline(
            b"target.txt".to_vec(),
            0o644,
            1,
            b"original".to_vec(),
        )],
        cas.as_ref(),
    )
    .unwrap();

    let mnt = MountInstance::new(
        MountConfig {
            mount_id: "orph".into(),
            root_shard_id: root,
            scratch_root: tmp.join("scratch"),
            read_only: false,
        },
        Arc::clone(&cas),
    )
    .unwrap();

    let (old_ino, _) = mnt.lookup(ROOT_INO, b"target.txt").unwrap();
    let _handle = mnt.open_handle(old_ino, false, false).unwrap();

    // Unlink while held open, then recreate the exact same name!
    mnt.unlink(ROOT_INO, b"target.txt").unwrap();
    let (new_ino, _) = mnt.create(ROOT_INO, b"target.txt", 0o644).unwrap();
    assert_ne!(old_ino, new_ino);
    mnt.write(new_ino, 0, b"replacement").unwrap();

    // Write through the unlinked orphan inode -> must NOT overwrite replacement or resurrect!
    mnt.write(old_ino, 0, b"orphan-data").unwrap();
    assert_eq!(mnt.read(old_ino, 0, 32).unwrap(), b"orphan-data");
    assert_eq!(mnt.lookup(ROOT_INO, b"target.txt").unwrap().0, new_ino);
    assert_eq!(mnt.read(new_ino, 0, 32).unwrap(), b"replacement");

    // Snapshot must record "replacement", NOT "orphan-data".
    let snap = mnt.snapshot(None).unwrap();
    let check = MountInstance::new(
        MountConfig {
            mount_id: "orph-check".into(),
            root_shard_id: snap.new_root_shard_id,
            scratch_root: tmp.join("scratch"),
            read_only: true,
        },
        Arc::clone(&cas),
    )
    .unwrap();
    let (c_ino, _) = check.lookup(ROOT_INO, b"target.txt").unwrap();
    assert_eq!(check.read(c_ino, 0, 32).unwrap(), b"replacement");

    mnt.release_handle(old_ino);
    let _ = fs::remove_dir_all(&tmp);
}

#[test]
fn opaque_mkdir_o1_dir_rename_cycle_check_readdir_pagination_and_swap_subtree() {
    let tmp = temp_dir("ns-ops");
    let cas = setup_cas(&tmp);
    let leaf_dir = build_prolly_dir(
        &[DirEntryInput::file_inline(
            b"inside.txt".to_vec(),
            0o644,
            1,
            b"old-secret".to_vec(),
        )],
        cas.as_ref(),
    )
    .unwrap();
    let root = build_prolly_dir(
        &[DirEntryInput::dir(b"dirA".to_vec(), 0o755, 1, leaf_dir)],
        cas.as_ref(),
    )
    .unwrap();

    let mnt = MountInstance::new(
        MountConfig {
            mount_id: "ns".into(),
            root_shard_id: root,
            scratch_root: tmp.join("scratch"),
            read_only: false,
        },
        Arc::clone(&cas),
    )
    .unwrap();

    // 1. rmdir on non-empty base dir must fail ENOTEMPTY; after unlinking child, rmdir + mkdir is opaque!
    assert!(matches!(mnt.rmdir(ROOT_INO, b"dirA"), Err(FsError::NotEmpty)));
    let (dir_a, _) = mnt.lookup(ROOT_INO, b"dirA").unwrap();
    mnt.unlink(dir_a, b"inside.txt").unwrap();
    mnt.rmdir(ROOT_INO, b"dirA").unwrap();
    let (new_dir_a, _) = mnt.mkdir(ROOT_INO, b"dirA", 0o755).unwrap();
    assert!(matches!(
        mnt.lookup(new_dir_a, b"inside.txt"),
        Err(FsError::NotFound)
    ));

    // 2. Re-attach leaf_dir via SWAP_SUBTREE at /mounted_sub
    let swap = mnt.swap_subtree(&[b"mounted_sub"], leaf_dir).unwrap();
    let (in_ino, _) = mnt.lookup(swap.new_subtree_ino, b"inside.txt").unwrap();
    assert_eq!(mnt.read(in_ino, 0, 32).unwrap(), b"old-secret");

    // 3. O(1) directory rename & cycle rejection
    let (sub_child, _) = mnt.mkdir(swap.new_subtree_ino, b"child", 0o755).unwrap();
    assert!(mnt
        .rename(ROOT_INO, b"mounted_sub", sub_child, b"cycle")
        .is_err());
    mnt.rename(ROOT_INO, b"mounted_sub", ROOT_INO, b"renamed_sub")
        .unwrap();
    assert!(matches!(
        mnt.lookup(ROOT_INO, b"mounted_sub"),
        Err(FsError::NotFound)
    ));
    let (ren_ino, _) = mnt.lookup(ROOT_INO, b"renamed_sub").unwrap();
    assert_eq!(ren_ino, swap.new_subtree_ino);

    // 4. Pinned readdir pagination: cookies start at 1 ('.'), 2 ('..'), >= 3, and stay stable during unlink!
    let dh = mnt.opendir(ROOT_INO).unwrap();
    let page1 = dh.read_from_cookie(0, 2);
    assert_eq!(page1[0].name, b".");
    assert_eq!(page1[0].cookie, 1);
    assert_eq!(page1[1].name, b"..");
    assert_eq!(page1[1].cookie, 2);
    // Unlink an entry mid-iteration -> pinned DirHandle does not skip or loop!
    mnt.rmdir(ROOT_INO, b"dirA").unwrap();
    let page2 = dh.read_from_cookie(page1[1].cookie, 10);
    assert!(page2.iter().any(|e| e.name == b"renamed_sub"));
    let last_cookie = page2.last().unwrap().cookie;
    assert!(dh.read_from_cookie(last_cookie, 10).is_empty());

    // 5. SWAP_SUBTREE replacement detaches old deltas so snapshot does not resurrect them!
    let dirty_in_old = mnt.create(ren_ino, b"stale_dirty.txt", 0o644).unwrap().0;
    mnt.write(dirty_in_old, 0, b"should-vanish").unwrap();
    let fresh_sub = build_prolly_dir(
        &[DirEntryInput::file_inline(
            b"fresh.txt".to_vec(),
            0o644,
            2,
            b"new-world".to_vec(),
        )],
        cas.as_ref(),
    )
    .unwrap();
    mnt.swap_subtree(&[b"renamed_sub"], fresh_sub).unwrap();
    let snap = mnt.snapshot(None).unwrap();
    let check = MountInstance::new(
        MountConfig {
            mount_id: "swap-check".into(),
            root_shard_id: snap.new_root_shard_id,
            scratch_root: tmp.join("scratch"),
            read_only: true,
        },
        Arc::clone(&cas),
    )
    .unwrap();
    let (c_sub, _) = check.lookup(ROOT_INO, b"renamed_sub").unwrap();
    assert!(check.lookup(c_sub, b"fresh.txt").is_ok());
    assert!(matches!(
        check.lookup(c_sub, b"stale_dirty.txt"),
        Err(FsError::NotFound)
    ));

    let _ = fs::remove_dir_all(&tmp);
}

#[test]
fn chunked_sparse_file_per_chunk_cow_cross_boundary_read_and_snapshot() {
    let tmp = temp_dir("chunked");
    let cas = setup_cas(&tmp);

    // 20 MiB sparse chunked file (5 x 4 MiB chunks): chunk 0 has data, chunks 1..4 are ZERO holes.
    let cs = DEFAULT_CHUNK_SIZE as usize;
    let file_size = (cs as u64) * 5;
    let mut c0_data = vec![0x11u8; cs];
    c0_data[cs - 4..].copy_from_slice(b"TAIL");
    let c0_id = cas.put_blob_bytes_local(&c0_data).unwrap();
    let (ext_id, ext_bytes) = ExtentShardBuilder::encode(
        file_size,
        DEFAULT_CHUNK_SIZE,
        &[c0_id, Hash256::ZERO, Hash256::ZERO, Hash256::ZERO, Hash256::ZERO],
    )
    .unwrap();
    cas.put_extent_shard_local(ext_bytes).unwrap();

    let root = build_prolly_dir(
        &[DirEntryInput::file_chunked(
            b"sparse20m.bin".to_vec(),
            0o644,
            file_size,
            1,
            ext_id,
        )],
        cas.as_ref(),
    )
    .unwrap();

    let mnt = MountInstance::new(
        MountConfig {
            mount_id: "ch".into(),
            root_shard_id: root,
            scratch_root: tmp.join("scratch"),
            read_only: false,
        },
        Arc::clone(&cas),
    )
    .unwrap();

    let (ino, _) = mnt.lookup(ROOT_INO, b"sparse20m.bin").unwrap();
    // Cross-boundary read spanning chunk 0 tail + chunk 1 hole
    let cross = mnt.read(ino, (cs as u64) - 4, 12).unwrap();
    assert_eq!(&cross[..4], b"TAIL");
    assert_eq!(&cross[4..], &[0u8; 8]);

    // Write 8 bytes straddling chunk 2 -> chunk 3 boundary (only chunks 2 & 3 copied up!)
    let _wr_open = mnt.open_handle(ino, true, false).unwrap();
    let boundary = (cs as u64) * 3 - 4;
    mnt.write(ino, boundary, b"ABCDEFGH").unwrap();
    mnt.release_handle(ino);
    assert_eq!(mnt.read(ino, boundary, 8).unwrap(), b"ABCDEFGH");

    // Snapshot & remount verify exact bytes and untouched holes
    let snap = mnt.snapshot(None).unwrap();
    let check = MountInstance::new(
        MountConfig {
            mount_id: "ch-check".into(),
            root_shard_id: snap.new_root_shard_id,
            scratch_root: tmp.join("scratch"),
            read_only: true,
        },
        Arc::clone(&cas),
    )
    .unwrap();
    let (c_ino, attrs) = check.lookup(ROOT_INO, b"sparse20m.bin").unwrap();
    assert_eq!(attrs.size, file_size);
    assert_eq!(check.read(c_ino, boundary, 8).unwrap(), b"ABCDEFGH");
    assert_eq!(check.read(c_ino, (cs as u64) - 4, 4).unwrap(), b"TAIL");
    assert_eq!(check.read(c_ino, (cs as u64) * 4, 16).unwrap(), &[0u8; 16]);

    let _ = fs::remove_dir_all(&tmp);
}

#[test]
fn differential_randomized_ops_against_reference_model() {
    let tmp = temp_dir("diff-model");
    let cas = setup_cas(&tmp);
    let root0 = build_prolly_dir(&[], cas.as_ref()).unwrap();
    let mnt = MountInstance::new(
        MountConfig {
            mount_id: "diff".into(),
            root_shard_id: root0,
            scratch_root: tmp.join("scratch"),
            read_only: false,
        },
        Arc::clone(&cas),
    )
    .unwrap();

    // Simple flat-path reference model for root + 1-level subdirs (`a`, `b`, `c`).
    let mut ref_files: BTreeMap<String, Vec<u8>> = BTreeMap::new();
    let mut rng: u64 = 0x1234_5678_9abc_def0;
    let mut next_rand = || {
        rng ^= rng << 13;
        rng ^= rng >> 7;
        rng ^= rng << 17;
        rng
    };

    let names: Vec<String> = (0..24).map(|i| format!("f_{i:02}.dat")).collect();

    for step in 0..250 {
        let op = next_rand() % 6;
        let idx = (next_rand() as usize) % names.len();
        let name = &names[idx];

        match op {
            0 => {
                // create or overwrite
                let data_len = ((next_rand() % 6000) + 1) as usize; // spans both <=4K inline and >4K blob!
                let byte = (step & 0xff) as u8;
                let payload = vec![byte; data_len];
                let ino = match mnt.lookup(ROOT_INO, name.as_bytes()) {
                    Ok((i, _)) => {
                        mnt.setattr(i, None, Some(0), None).unwrap();
                        i
                    }
                    Err(FsError::NotFound) => mnt.create(ROOT_INO, name.as_bytes(), 0o644).unwrap().0,
                    Err(e) => panic!("unexpected lookup error: {e}"),
                };
                mnt.write(ino, 0, &payload).unwrap();
                ref_files.insert(name.clone(), payload);
            }
            1 => {
                // partial write
                if let Some(ref_buf) = ref_files.get_mut(name) {
                    let (ino, _) = mnt.lookup(ROOT_INO, name.as_bytes()).unwrap();
                    let off = (next_rand() as usize) % (ref_buf.len() + 64);
                    let patch = vec![(step as u8).wrapping_mul(7); 37];
                    mnt.write(ino, off as u64, &patch).unwrap();
                    if off + patch.len() > ref_buf.len() {
                        ref_buf.resize(off + patch.len(), 0);
                    }
                    ref_buf[off..off + patch.len()].copy_from_slice(&patch);
                }
            }
            2 => {
                // unlink
                if ref_files.remove(name).is_some() {
                    mnt.unlink(ROOT_INO, name.as_bytes()).unwrap();
                }
            }
            3 => {
                // rename
                let dst_idx = (next_rand() as usize) % names.len();
                let dst = &names[dst_idx];
                if let Some(data) = ref_files.remove(name) {
                    mnt.rename(ROOT_INO, name.as_bytes(), ROOT_INO, dst.as_bytes())
                        .unwrap();
                    ref_files.insert(dst.clone(), data);
                }
            }
            4 => {
                // truncate
                if let Some(ref_buf) = ref_files.get_mut(name) {
                    let (ino, _) = mnt.lookup(ROOT_INO, name.as_bytes()).unwrap();
                    let new_len = (next_rand() as usize) % (ref_buf.len() + 1);
                    mnt.setattr(ino, None, Some(new_len as u64), None).unwrap();
                    ref_buf.resize(new_len, 0);
                }
            }
            _ => {
                // periodic SNAPSHOT + ADVANCE_BASE + full equivalence check!
                let snap = mnt.snapshot(None).unwrap();
                let remount = MountInstance::new(
                    MountConfig {
                        mount_id: format!("remount-{step}"),
                        root_shard_id: snap.new_root_shard_id,
                        scratch_root: tmp.join("scratch"),
                        read_only: true,
                    },
                    Arc::clone(&cas),
                )
                .unwrap();

                for m in [&mnt, &remount] {
                    let dh = m.opendir(ROOT_INO).unwrap();
                    let listed: Vec<String> = dh
                        .read_from_cookie(2, 1000)
                        .iter()
                        .map(|e| String::from_utf8(e.name.clone()).unwrap())
                        .collect();
                    let expected: Vec<String> = ref_files.keys().cloned().collect();
                    assert_eq!(listed, expected, "readdir mismatch at step {step}");

                    for (k, exp_bytes) in &ref_files {
                        let (ino, attrs) = m.lookup(ROOT_INO, k.as_bytes()).unwrap();
                        assert_eq!(attrs.size as usize, exp_bytes.len());
                        let got = m.read(ino, 0, exp_bytes.len() + 16).unwrap();
                        assert_eq!(&got, exp_bytes, "content mismatch for {k} at step {step}");
                    }
                }
            }
        }
    }

    let _ = fs::remove_dir_all(&tmp);
}

fn fill_u32_pattern(seq: u32, len: usize) -> Vec<u8> {
    assert_eq!(len % 4, 0);
    let mut buf = vec![0u8; len];
    let bytes = seq.to_le_bytes();
    for chunk in buf.chunks_exact_mut(4) {
        chunk.copy_from_slice(&bytes);
    }
    buf
}

fn assert_uniform_u32_pattern(data: &[u8], context: &str) -> u32 {
    assert!(
        !data.is_empty() && data.len() % 4 == 0,
        "{context}: unexpected len {}",
        data.len()
    );
    let first = u32::from_le_bytes(data[0..4].try_into().unwrap());
    for (idx, chunk) in data.chunks_exact(4).enumerate() {
        let v = u32::from_le_bytes(chunk.try_into().unwrap());
        assert_eq!(
            v, first,
            "{context}: torn write detected at word {idx} (expected {first}, got {v})"
        );
    }
    first
}

#[test]
fn concurrent_write_and_snapshot_advance_base_never_loses_or_tears_writes() {
    let tmp = temp_dir("conc-write-snap");
    let cas = setup_cas(&tmp);

    const FIXED_LEN: usize = 64 * 1024;
    let init_fixed = fill_u32_pattern(0, FIXED_LEN);
    let init_fixed_cid = cas.put_blob_bytes_local(&init_fixed).unwrap();
    let init_grow = fill_u32_pattern(0, 1024);

    let root = build_prolly_dir(
        &[
            DirEntryInput::file_blob(
                b"fixed.bin".to_vec(),
                0o644,
                FIXED_LEN as u64,
                1,
                init_fixed_cid,
            ),
            DirEntryInput::file_inline(b"grow.bin".to_vec(), 0o644, 1, init_grow),
        ],
        cas.as_ref(),
    )
    .unwrap();

    let mnt = MountInstance::new(
        MountConfig {
            mount_id: "conc-ws".into(),
            root_shard_id: root,
            scratch_root: tmp.join("scratch"),
            read_only: false,
        },
        Arc::clone(&cas),
    )
    .unwrap();

    let (fixed_ino, _) = mnt.lookup(ROOT_INO, b"fixed.bin").unwrap();
    let (grow_ino, _) = mnt.lookup(ROOT_INO, b"grow.bin").unwrap();
    let done = Arc::new(AtomicBool::new(false));

    let snap_mnt = Arc::clone(&mnt);
    let snap_cas = Arc::clone(&cas);
    let snap_tmp = tmp.clone();
    let snap_done = Arc::clone(&done);
    let snapshotter = thread::spawn(move || {
        let mut prev_fixed_seq = 0u32;
        let mut prev_grow_seq = 0u32;
        let mut snaps = 0usize;

        while !snap_done.load(Ordering::Acquire) || snaps < 8 {
            let frozen = snap_mnt.seal_snapshot().unwrap();
            let plan = materialize_snapshot(&snap_cas, &frozen).unwrap();
            let snap_root = plan.new_base_root;
            assert!(snap_mnt.advance_base(plan).unwrap());

            let ro = MountInstance::new(
                MountConfig {
                    mount_id: format!("ro-{snaps}"),
                    root_shard_id: snap_root,
                    scratch_root: snap_tmp.join("scratch"),
                    read_only: true,
                },
                Arc::clone(&snap_cas),
            )
            .unwrap();

            let (f_ino, f_attrs) = ro.lookup(ROOT_INO, b"fixed.bin").unwrap();
            assert_eq!(f_attrs.size as usize, FIXED_LEN);
            let f_bytes = ro.read(f_ino, 0, FIXED_LEN + 64).unwrap();
            assert_eq!(f_bytes.len(), FIXED_LEN);
            let f_seq = assert_uniform_u32_pattern(&f_bytes, "fixed.bin snapshot");
            assert!(
                f_seq >= prev_fixed_seq,
                "fixed.bin regressed across snapshots: {f_seq} < {prev_fixed_seq}"
            );
            prev_fixed_seq = f_seq;

            let (g_ino, g_attrs) = ro.lookup(ROOT_INO, b"grow.bin").unwrap();
            let g_bytes = ro.read(g_ino, 0, (g_attrs.size as usize) + 64).unwrap();
            assert_eq!(
                g_bytes.len(),
                g_attrs.size as usize,
                "grow.bin attrs.size mismatch in snapshot {snaps}"
            );
            let g_seq = assert_uniform_u32_pattern(&g_bytes, "grow.bin snapshot");
            assert_eq!(
                g_bytes.len(),
                1024 + (g_seq as usize) * 256,
                "grow.bin size does not match sequence {g_seq} in snapshot {snaps}"
            );
            assert!(
                g_seq >= prev_grow_seq,
                "grow.bin regressed across snapshots: {g_seq} < {prev_grow_seq}"
            );
            prev_grow_seq = g_seq;

            snaps += 1;
            if snap_done.load(Ordering::Acquire) && snaps >= 8 {
                break;
            }
        }
        snaps
    });

    const ROUNDS: u32 = 120;
    for seq in 1..=ROUNDS {
        let fixed_payload = fill_u32_pattern(seq, FIXED_LEN);
        assert_eq!(mnt.write(fixed_ino, 0, &fixed_payload).unwrap(), FIXED_LEN);
        // Immediate readback must NEVER lose an acknowledged write across ADVANCE_BASE!
        let f_attrs = mnt.getattr(fixed_ino).unwrap();
        assert_eq!(f_attrs.size as usize, FIXED_LEN);
        let f_got = mnt.read(fixed_ino, 0, FIXED_LEN + 64).unwrap();
        assert_eq!(
            assert_uniform_u32_pattern(&f_got, "fixed.bin live readback"),
            seq,
            "acknowledged write seq={seq} lost on fixed.bin"
        );

        let grow_len = 1024 + (seq as usize) * 256;
        let grow_payload = fill_u32_pattern(seq, grow_len);
        assert_eq!(mnt.write(grow_ino, 0, &grow_payload).unwrap(), grow_len);
        let g_attrs = mnt.getattr(grow_ino).unwrap();
        assert_eq!(g_attrs.size as usize, grow_len);
        let g_got = mnt.read(grow_ino, 0, grow_len + 64).unwrap();
        assert_eq!(g_got.len(), grow_len);
        assert_eq!(
            assert_uniform_u32_pattern(&g_got, "grow.bin live readback"),
            seq,
            "acknowledged write seq={seq} lost on grow.bin"
        );
    }

    done.store(true, Ordering::Release);
    let snaps = snapshotter.join().unwrap();
    assert!(snaps >= 8);

    // Final snapshot must persist the final acknowledged writes verbatim.
    let final_snap = mnt.snapshot(None).unwrap();
    let check = MountInstance::new(
        MountConfig {
            mount_id: "conc-ws-final".into(),
            root_shard_id: final_snap.new_root_shard_id,
            scratch_root: tmp.join("scratch"),
            read_only: true,
        },
        Arc::clone(&cas),
    )
    .unwrap();
    let (cf, _) = check.lookup(ROOT_INO, b"fixed.bin").unwrap();
    assert_eq!(
        assert_uniform_u32_pattern(&check.read(cf, 0, FIXED_LEN + 64).unwrap(), "final fixed"),
        ROUNDS
    );
    let (cg, cg_attrs) = check.lookup(ROOT_INO, b"grow.bin").unwrap();
    let final_grow_len = 1024 + (ROUNDS as usize) * 256;
    assert_eq!(cg_attrs.size as usize, final_grow_len);
    assert_eq!(
        assert_uniform_u32_pattern(
            &check.read(cg, 0, final_grow_len + 64).unwrap(),
            "final grow"
        ),
        ROUNDS
    );

    let _ = fs::remove_dir_all(&tmp);
}

#[test]
fn concurrent_write_and_truncate_never_detaches_or_corrupts_size() {
    let tmp = temp_dir("conc-write-trunc");
    let cas = setup_cas(&tmp);

    const WRITE_LEN: usize = 32 * 1024;
    const SHORT_LEN: usize = 4096;
    let init_cid = cas.put_blob_bytes_local(&vec![1u8; WRITE_LEN]).unwrap();
    let root = build_prolly_dir(
        &[DirEntryInput::file_blob(
            b"target.bin".to_vec(),
            0o644,
            WRITE_LEN as u64,
            1,
            init_cid,
        )],
        cas.as_ref(),
    )
    .unwrap();

    let mnt = MountInstance::new(
        MountConfig {
            mount_id: "conc-wt".into(),
            root_shard_id: root,
            scratch_root: tmp.join("scratch"),
            read_only: false,
        },
        Arc::clone(&cas),
    )
    .unwrap();
    let (ino, _) = mnt.lookup(ROOT_INO, b"target.bin").unwrap();
    let done = Arc::new(AtomicBool::new(false));

    let assert_valid_file_state = |bytes: &[u8], attrs_size: u64, ctx: &str| {
        assert_eq!(
            bytes.len(),
            attrs_size as usize,
            "{ctx}: attrs.size ({attrs_size}) != readable bytes ({})",
            bytes.len()
        );
        assert!(
            matches!(bytes.len(), 0 | SHORT_LEN | WRITE_LEN),
            "{ctx}: unexpected file length {}",
            bytes.len()
        );
        if let Some(&first) = bytes.first() {
            assert!(
                bytes.iter().all(|&b| b == first),
                "{ctx}: mixed/torn bytes detected (len={})",
                bytes.len()
            );
        }
    };

    let w_mnt = Arc::clone(&mnt);
    let writer = thread::spawn(move || {
        for i in 1..=200u32 {
            let tag = ((i % 250) + 1) as u8;
            let payload = vec![tag; WRITE_LEN];
            assert_eq!(w_mnt.write(ino, 0, &payload).unwrap(), WRITE_LEN);
        }
    });

    let t_mnt = Arc::clone(&mnt);
    let truncator = thread::spawn(move || {
        for i in 0..200u32 {
            match i % 3 {
                0 => {
                    t_mnt.setattr(ino, None, Some(0), None).unwrap();
                }
                1 => {
                    t_mnt
                        .setattr(ino, None, Some(SHORT_LEN as u64), None)
                        .unwrap();
                }
                _ => {
                    let _ = t_mnt.open_handle(ino, true, true).unwrap();
                    t_mnt.release_handle(ino);
                }
            }
        }
    });

    let s_mnt = Arc::clone(&mnt);
    let s_cas = Arc::clone(&cas);
    let s_tmp = tmp.clone();
    let s_done = Arc::clone(&done);
    let snapshotter = thread::spawn(move || {
        let mut snaps = 0usize;
        while !s_done.load(Ordering::Acquire) || snaps < 6 {
            let snap = s_mnt.snapshot(None).unwrap();
            let ro = MountInstance::new(
                MountConfig {
                    mount_id: format!("wt-ro-{snaps}"),
                    root_shard_id: snap.new_root_shard_id,
                    scratch_root: s_tmp.join("scratch"),
                    read_only: true,
                },
                Arc::clone(&s_cas),
            )
            .unwrap();
            let (r_ino, r_attrs) = ro.lookup(ROOT_INO, b"target.bin").unwrap();
            let r_bytes = ro.read(r_ino, 0, WRITE_LEN + 64).unwrap();
            assert_valid_file_state(&r_bytes, r_attrs.size, "concurrent write+truncate snapshot");
            snaps += 1;
            if s_done.load(Ordering::Acquire) && snaps >= 6 {
                break;
            }
        }
        snaps
    });

    writer.join().unwrap();
    truncator.join().unwrap();
    done.store(true, Ordering::Release);
    assert!(snapshotter.join().unwrap() >= 6);

    // Live state must be internally consistent after all contention finishes.
    let live_attrs = mnt.getattr(ino).unwrap();
    let live_bytes = mnt.read(ino, 0, WRITE_LEN + 64).unwrap();
    assert_valid_file_state(&live_bytes, live_attrs.size, "post-contention live state");

    // A subsequent write must land cleanly on the live backing and survive snapshot.
    let final_payload = vec![0xEEu8; WRITE_LEN];
    mnt.write(ino, 0, &final_payload).unwrap();
    assert_eq!(mnt.getattr(ino).unwrap().size as usize, WRITE_LEN);
    assert_eq!(mnt.read(ino, 0, WRITE_LEN + 64).unwrap(), final_payload);
    let final_snap = mnt.snapshot(None).unwrap();
    let check = MountInstance::new(
        MountConfig {
            mount_id: "wt-final".into(),
            root_shard_id: final_snap.new_root_shard_id,
            scratch_root: tmp.join("scratch"),
            read_only: true,
        },
        Arc::clone(&cas),
    )
    .unwrap();
    let (c_ino, c_attrs) = check.lookup(ROOT_INO, b"target.bin").unwrap();
    assert_eq!(c_attrs.size as usize, WRITE_LEN);
    assert_eq!(check.read(c_ino, 0, WRITE_LEN + 64).unwrap(), final_payload);

    let _ = fs::remove_dir_all(&tmp);
}

#[test]
fn concurrent_chunked_write_snapshot_and_truncate_consistency() {
    let tmp = temp_dir("conc-chunked");
    let cas = setup_cas(&tmp);

    let cs = DEFAULT_CHUNK_SIZE as usize;
    let file_size = (cs as u64) * 4;
    let init_chunk = vec![0u8; cs];
    let c0_id = cas.put_blob_bytes_local(&init_chunk).unwrap();
    let (ext_id, ext_bytes) = ExtentShardBuilder::encode(
        file_size,
        DEFAULT_CHUNK_SIZE,
        &[c0_id, Hash256::ZERO, Hash256::ZERO, Hash256::ZERO],
    )
    .unwrap();
    cas.put_extent_shard_local(ext_bytes).unwrap();

    let root = build_prolly_dir(
        &[
            DirEntryInput::file_chunked(
                b"chunked_snap.bin".to_vec(),
                0o644,
                file_size,
                1,
                ext_id,
            ),
            DirEntryInput::file_chunked(
                b"chunked_trunc_nz.bin".to_vec(),
                0o644,
                file_size,
                1,
                ext_id,
            ),
            DirEntryInput::file_chunked(
                b"chunked_trunc_zero.bin".to_vec(),
                0o644,
                file_size,
                1,
                ext_id,
            ),
        ],
        cas.as_ref(),
    )
    .unwrap();

    let mnt = MountInstance::new(
        MountConfig {
            mount_id: "conc-ch".into(),
            root_shard_id: root,
            scratch_root: tmp.join("scratch"),
            read_only: false,
        },
        Arc::clone(&cas),
    )
    .unwrap();

    // Part A: Cross-chunk `write_chunked()` racing with `seal_snapshot` + `advance_base`.
    let (snap_ino, _) = mnt.lookup(ROOT_INO, b"chunked_snap.bin").unwrap();
    const CROSS_LEN: usize = 64 * 1024;
    let boundary_off = (cs as u64) * 2 - (CROSS_LEN as u64 / 2);

    let done_a = Arc::new(AtomicBool::new(false));
    let s_mnt = Arc::clone(&mnt);
    let s_cas = Arc::clone(&cas);
    let s_tmp = tmp.clone();
    let s_done = Arc::clone(&done_a);
    let snap_thread = thread::spawn(move || {
        let mut prev_seq = 0u32;
        let mut snaps = 0usize;
        while !s_done.load(Ordering::Acquire) || snaps < 5 {
            let frozen = s_mnt.seal_snapshot().unwrap();
            let plan = materialize_snapshot(&s_cas, &frozen).unwrap();
            let snap_root = plan.new_base_root;
            assert!(s_mnt.advance_base(plan).unwrap());

            let ro = MountInstance::new(
                MountConfig {
                    mount_id: format!("ch-ro-{snaps}"),
                    root_shard_id: snap_root,
                    scratch_root: s_tmp.join("scratch"),
                    read_only: true,
                },
                Arc::clone(&s_cas),
            )
            .unwrap();
            let (r_ino, r_attrs) = ro.lookup(ROOT_INO, b"chunked_snap.bin").unwrap();
            assert_eq!(r_attrs.size, file_size);
            let got = ro.read(r_ino, boundary_off, CROSS_LEN).unwrap();
            let seq = assert_uniform_u32_pattern(&got, "chunked cross-boundary snapshot");
            assert!(
                seq >= prev_seq,
                "chunked snapshot regressed: {seq} < {prev_seq}"
            );
            prev_seq = seq;
            snaps += 1;
            if s_done.load(Ordering::Acquire) && snaps >= 5 {
                break;
            }
        }
        snaps
    });

    const CHUNK_ROUNDS: u32 = 40;
    for seq in 1..=CHUNK_ROUNDS {
        let payload = fill_u32_pattern(seq, CROSS_LEN);
        assert_eq!(
            mnt.write(snap_ino, boundary_off, &payload).unwrap(),
            CROSS_LEN
        );
        // Immediate readback must never lose an acknowledged cross-chunk write across ADVANCE_BASE.
        let got = mnt.read(snap_ino, boundary_off, CROSS_LEN).unwrap();
        assert_eq!(
            assert_uniform_u32_pattern(&got, "chunked live readback"),
            seq,
            "acknowledged cross-chunk write seq={seq} lost"
        );
    }

    done_a.store(true, Ordering::Release);
    assert!(snap_thread.join().unwrap() >= 5);

    // Part B: Concurrent `write_chunked()` + non-zero chunked truncate (stays `Chunked`)
    // AND concurrent `write_chunked()` + `truncate(0)` (`Chunked` -> `DirtyScratch`) + `snapshot()`.
    let (trunc_nz_ino, _) = mnt.lookup(ROOT_INO, b"chunked_trunc_nz.bin").unwrap();
    let (trunc_zero_ino, _) = mnt.lookup(ROOT_INO, b"chunked_trunc_zero.bin").unwrap();
    let done_b = Arc::new(AtomicBool::new(false));

    let w_mnt = Arc::clone(&mnt);
    let writer_b = thread::spawn(move || {
        for i in 1..=60u32 {
            let tag = ((i % 200) + 1) as u8;
            let payload = vec![tag; 16 * 1024];
            let cross_off = (cs as u64) - 8 * 1024;
            assert_eq!(
                w_mnt.write(trunc_nz_ino, cross_off, &payload).unwrap(),
                payload.len(),
                "write_chunked during non-zero chunked truncate must succeed"
            );
            let off_z = if i % 2 == 0 { 0 } else { cross_off };
            assert_eq!(
                w_mnt.write(trunc_zero_ino, off_z, &payload).unwrap(),
                payload.len(),
                "write during Chunked->DirtyScratch truncate(0) must never fail"
            );
        }
    });

    let t_mnt = Arc::clone(&mnt);
    let trunc_b = thread::spawn(move || {
        for i in 0..40u32 {
            let nz_size = if i % 2 == 0 {
                (cs as u64) + 4096
            } else {
                (cs as u64) * 2 + 8192
            };
            t_mnt
                .setattr(trunc_nz_ino, None, Some(nz_size), None)
                .unwrap();

            let z_size = match i % 3 {
                0 => (cs as u64) + 4096,
                1 => 0,
                _ => 8192,
            };
            t_mnt
                .setattr(trunc_zero_ino, None, Some(z_size), None)
                .unwrap();
        }
    });

    let sb_mnt = Arc::clone(&mnt);
    let sb_done = Arc::clone(&done_b);
    let snap_b = thread::spawn(move || {
        let mut snaps = 0usize;
        while !sb_done.load(Ordering::Acquire) || snaps < 3 {
            sb_mnt.snapshot(None).unwrap();
            snaps += 1;
            if sb_done.load(Ordering::Acquire) && snaps >= 3 {
                break;
            }
        }
        snaps
    });

    writer_b.join().unwrap();
    trunc_b.join().unwrap();
    done_b.store(true, Ordering::Release);
    assert!(snap_b.join().unwrap() >= 3);

    // Final snapshot consistency check after `Chunked` + truncate + snapshot contention.
    let final_snap = mnt.snapshot(None).unwrap();
    let check = MountInstance::new(
        MountConfig {
            mount_id: "ch-final".into(),
            root_shard_id: final_snap.new_root_shard_id,
            scratch_root: tmp.join("scratch"),
            read_only: true,
        },
        Arc::clone(&cas),
    )
    .unwrap();
    let (cs_ino, cs_attrs) = check.lookup(ROOT_INO, b"chunked_snap.bin").unwrap();
    assert_eq!(cs_attrs.size, file_size);
    assert_eq!(
        assert_uniform_u32_pattern(
            &check.read(cs_ino, boundary_off, CROSS_LEN).unwrap(),
            "final chunked_snap"
        ),
        CHUNK_ROUNDS
    );

    for (name, live_ino) in [
        (&b"chunked_trunc_nz.bin"[..], trunc_nz_ino),
        (&b"chunked_trunc_zero.bin"[..], trunc_zero_ino),
    ] {
        let (ct_ino, ct_attrs) = check.lookup(ROOT_INO, name).unwrap();
        let live_t_attrs = mnt.getattr(live_ino).unwrap();
        assert_eq!(ct_attrs.size, live_t_attrs.size);
        let read_back = check.read(ct_ino, 0, (ct_attrs.size as usize) + 64).unwrap();
        assert_eq!(read_back.len(), ct_attrs.size as usize);
    }

    let _ = fs::remove_dir_all(&tmp);
}
#[test]
fn mount_instance_rejects_invalid_and_traversal_mount_ids() {
    let tmp = temp_dir("mount-id-validation");
    let scratch_root = tmp.join("scratch");
    let escape_dir = tmp.join("escape");
    fs::create_dir_all(&scratch_root).unwrap();
    fs::create_dir_all(&escape_dir).unwrap();
    fs::write(scratch_root.join("live.txt"), b"keep").unwrap();
    fs::write(escape_dir.join("outside.txt"), b"outside").unwrap();

    let cas = setup_cas(&tmp);
    let root = build_prolly_dir(&[], cas.as_ref()).unwrap();

    for bad in [
        "",
        ".",
        "..",
        "../escape",
        "/tmp/evil",
        "x,allow_other",
        "a/b",
        "a\\b",
    ] {
        let res = MountInstance::new(
            MountConfig {
                mount_id: bad.into(),
                root_shard_id: root,
                scratch_root: scratch_root.clone(),
                read_only: false,
            },
            Arc::clone(&cas),
        );
        assert!(
            matches!(res, Err(FsError::InvalidArg(_))),
            "expected InvalidArg for mount_id {bad:?}"
        );
    }

    assert_eq!(fs::read(scratch_root.join("live.txt")).unwrap(), b"keep");
    assert_eq!(fs::read(escape_dir.join("outside.txt")).unwrap(), b"outside");
    let _ = fs::remove_dir_all(&tmp);
}

#[test]
fn mount_instance_reuse_same_mount_id_while_old_arc_alive() {
    let tmp = temp_dir("mount-id-reuse");
    let scratch_root = tmp.join("scratch");
    let cas = setup_cas(&tmp);
    let root = build_prolly_dir(
        &[DirEntryInput::file_inline(
            b"seed.txt".to_vec(),
            0o644,
            1,
            b"seed".to_vec(),
        )],
        cas.as_ref(),
    )
    .unwrap();

    let old_mnt = MountInstance::new(
        MountConfig {
            mount_id: "reused-mnt".into(),
            root_shard_id: root,
            scratch_root: scratch_root.clone(),
            read_only: false,
        },
        Arc::clone(&cas),
    )
    .unwrap();
    let (old_ino, _) = old_mnt.create(ROOT_INO, b"old.txt", 0o644).unwrap();
    old_mnt.write(old_ino, 0, b"old-content").unwrap();

    // New mount reuses the same mount_id while `old_mnt` Arc is still alive.
    let new_mnt = MountInstance::new(
        MountConfig {
            mount_id: "reused-mnt".into(),
            root_shard_id: root,
            scratch_root: scratch_root.clone(),
            read_only: false,
        },
        Arc::clone(&cas),
    )
    .unwrap();
    let (new_ino, _) = new_mnt.create(ROOT_INO, b"new.txt", 0o644).unwrap();
    new_mnt.write(new_ino, 0, b"new-content").unwrap();

    // Dropping old_mnt must NOT delete new_mnt's scratch directory or files!
    drop(old_mnt);

    assert_eq!(new_mnt.read(new_ino, 0, 64).unwrap(), b"new-content");
    let (extra_ino, _) = new_mnt.create(ROOT_INO, b"after_drop.txt", 0o644).unwrap();
    new_mnt.write(extra_ino, 0, b"still-working").unwrap();

    let snap = new_mnt.snapshot(None).unwrap();
    let verify = MountInstance::new(
        MountConfig {
            mount_id: "verify-after-reuse".into(),
            root_shard_id: snap.new_root_shard_id,
            scratch_root,
            read_only: true,
        },
        Arc::clone(&cas),
    )
    .unwrap();
    let (v_new, _) = verify.lookup(ROOT_INO, b"new.txt").unwrap();
    let (v_extra, _) = verify.lookup(ROOT_INO, b"after_drop.txt").unwrap();
    assert_eq!(verify.read(v_new, 0, 64).unwrap(), b"new-content");
    assert_eq!(verify.read(v_extra, 0, 64).unwrap(), b"still-working");

    let _ = fs::remove_dir_all(&tmp);
}

fn verify_chunked_extent_invariants(
    cas: &CasStore,
    root_shard_id: Hash256,
    name: &[u8],
    expected_size: u64,
) -> Arc<merklefs_format::ValidatedExtent> {
    let (leaf, idx) = lookup_prolly_dir(root_shard_id, name, cas)
        .unwrap()
        .expect("chunked file entry missing from snapshot");
    let e = leaf.entry(idx);
    assert_ne!(e.flags & ENTRY_FLAG_CHUNKED, 0, "expected ENTRY_FLAG_CHUNKED");
    assert_eq!(e.size, expected_size);
    let ext = cas
        .ensure_extent_shard(e.target_id, Some(expected_size))
        .unwrap();
    for cidx in 0..ext.chunk_count() {
        let cid = ext.chunk_id(cidx);
        if !cid.is_zero() {
            let fd = cas.ensure_blob(cid).unwrap();
            assert_eq!(
                fd.size(),
                ext.chunk_len(cidx) as u64,
                "chunk {cidx} blob size mismatch (published interior/final chunks must be normalized)"
            );
        }
    }
    ext
}

#[test]
fn chunked_shrink_then_extend_zeroes_clean_and_dirty_boundary_and_persists() {
    let tmp = temp_dir("chunked-shrink-extend");
    let cas = setup_cas(&tmp);
    let cs = DEFAULT_CHUNK_SIZE as usize;
    let cs_u64 = cs as u64;
    let init_size = cs_u64 * 4; // 16 MiB

    let c0_id = cas.put_blob_bytes_local(&vec![0x11u8; cs]).unwrap();
    let c1_id = cas.put_blob_bytes_local(&vec![0x22u8; cs]).unwrap();
    let c2_id = cas.put_blob_bytes_local(&vec![0x33u8; cs]).unwrap();
    let c3_id = cas.put_blob_bytes_local(&vec![0x44u8; cs]).unwrap();
    let (ext_id, ext_bytes) =
        ExtentShardBuilder::encode(init_size, DEFAULT_CHUNK_SIZE, &[c0_id, c1_id, c2_id, c3_id])
            .unwrap();
    cas.put_extent_shard_local(ext_bytes).unwrap();

    let root = build_prolly_dir(
        &[
            DirEntryInput::file_chunked(b"clean.bin".to_vec(), 0o644, init_size, 1, ext_id),
            DirEntryInput::file_chunked(b"dirty.bin".to_vec(), 0o644, init_size, 1, ext_id),
        ],
        cas.as_ref(),
    )
    .unwrap();

    let mnt = MountInstance::new(
        MountConfig {
            mount_id: "ch-shrink".into(),
            root_shard_id: root,
            scratch_root: tmp.join("scratch"),
            read_only: false,
        },
        Arc::clone(&cas),
    )
    .unwrap();

    let shrink_size = cs_u64 + 4096;
    let extend_size = cs_u64 * 3 + 2 * 1024 * 1024; // 14 MiB

    // Case 1: Clean base boundary chunk shrunk mid-chunk, then extended via setattr(size).
    let (clean_ino, _) = mnt.lookup(ROOT_INO, b"clean.bin").unwrap();
    mnt.setattr(clean_ino, None, Some(shrink_size), None)
        .unwrap();
    mnt.setattr(clean_ino, None, Some(extend_size), None)
        .unwrap();

    // Case 2: Already-dirty boundary chunk shrunk mid-chunk, then extended via setattr(size).
    let (dirty_ino, _) = mnt.lookup(ROOT_INO, b"dirty.bin").unwrap();
    let dirty_patch = vec![0xAAu8; 64 * 1024];
    mnt.write(dirty_ino, cs_u64, &dirty_patch).unwrap();
    mnt.setattr(dirty_ino, None, Some(shrink_size), None)
        .unwrap();
    mnt.setattr(dirty_ino, None, Some(extend_size), None)
        .unwrap();

    let assert_file_matches = |m: &MountInstance, ino: u64, c1_prefix_byte: u8, label: &str| {
        assert_eq!(m.getattr(ino).unwrap().size, extend_size, "{label}: size");
        // Straddle the shrink boundary inside chunk 1.
        let straddle = m.read(ino, shrink_size - 2048, 8192).unwrap();
        assert_eq!(straddle.len(), 8192);
        assert!(
            straddle[..2048].iter().all(|&b| b == c1_prefix_byte),
            "{label}: bytes before shrink point corrupted"
        );
        assert!(
            straddle[2048..].iter().all(|&b| b == 0),
            "{label}: old bytes resurrected past shrink boundary"
        );
        // Full readback across all 14 MiB.
        let full = m.read(ino, 0, extend_size as usize + 64).unwrap();
        assert_eq!(full.len(), extend_size as usize);
        assert!(full[..cs].iter().all(|&b| b == 0x11), "{label}: chunk 0");
        assert!(
            full[cs..shrink_size as usize]
                .iter()
                .all(|&b| b == c1_prefix_byte),
            "{label}: chunk 1 valid prefix"
        );
        assert!(
            full[shrink_size as usize..].iter().all(|&b| b == 0),
            "{label}: bytes in [shrink_size, extend_size) must all be zero"
        );
    };

    assert_file_matches(&mnt, clean_ino, 0x22, "live clean.bin");
    assert_file_matches(&mnt, dirty_ino, 0xAA, "live dirty.bin");

    // SNAPSHOT and verify persisted ExtentShards + remounted readback.
    let snap = mnt.snapshot(None).unwrap();
    let clean_ext =
        verify_chunked_extent_invariants(&cas, snap.new_root_shard_id, b"clean.bin", extend_size);
    assert_eq!(clean_ext.chunk_id(0), c0_id, "unmodified chunk 0 should be reused");
    assert_ne!(clean_ext.chunk_id(1), c1_id, "boundary chunk 1 must be re-hashed");
    assert!(clean_ext.chunk_id(2).is_zero(), "wholly-truncated chunk 2 must be Hash256::ZERO");
    assert!(clean_ext.chunk_id(3).is_zero(), "wholly-truncated chunk 3 must be Hash256::ZERO");

    let dirty_ext =
        verify_chunked_extent_invariants(&cas, snap.new_root_shard_id, b"dirty.bin", extend_size);
    assert_eq!(dirty_ext.chunk_id(0), c0_id);
    assert_ne!(dirty_ext.chunk_id(1), c1_id);
    assert!(dirty_ext.chunk_id(2).is_zero());
    assert!(dirty_ext.chunk_id(3).is_zero());

    // Live mount after ADVANCE_BASE must still match.
    assert_file_matches(&mnt, clean_ino, 0x22, "post-advance clean.bin");
    assert_file_matches(&mnt, dirty_ino, 0xAA, "post-advance dirty.bin");

    // Fresh read-only remount from snapshot must match byte-for-byte.
    let ro = MountInstance::new(
        MountConfig {
            mount_id: "ch-shrink-ro".into(),
            root_shard_id: snap.new_root_shard_id,
            scratch_root: tmp.join("scratch"),
            read_only: true,
        },
        Arc::clone(&cas),
    )
    .unwrap();
    let (rc_ino, _) = ro.lookup(ROOT_INO, b"clean.bin").unwrap();
    let (rd_ino, _) = ro.lookup(ROOT_INO, b"dirty.bin").unwrap();
    assert_file_matches(&ro, rc_ino, 0x22, "remount clean.bin");
    assert_file_matches(&ro, rd_ino, 0xAA, "remount dirty.bin");

    let _ = fs::remove_dir_all(&tmp);
}

#[test]
fn chunked_shrink_then_write_past_eof_multi_cycle_and_truncate_zero() {
    let tmp = temp_dir("chunked-shrink-write");
    let cas = setup_cas(&tmp);
    let cs = DEFAULT_CHUNK_SIZE as usize;
    let cs_u64 = cs as u64;
    let init_size = cs_u64 * 4; // 16 MiB

    let c0_id = cas.put_blob_bytes_local(&vec![0x11u8; cs]).unwrap();
    let c1_id = cas.put_blob_bytes_local(&vec![0x22u8; cs]).unwrap();
    let c2_id = cas.put_blob_bytes_local(&vec![0x33u8; cs]).unwrap();
    let c3_id = cas.put_blob_bytes_local(&vec![0x44u8; cs]).unwrap();
    let (ext_id, ext_bytes) =
        ExtentShardBuilder::encode(init_size, DEFAULT_CHUNK_SIZE, &[c0_id, c1_id, c2_id, c3_id])
            .unwrap();
    cas.put_extent_shard_local(ext_bytes).unwrap();

    let root = build_prolly_dir(
        &[
            DirEntryInput::file_chunked(b"gap_write.bin".to_vec(), 0o644, init_size, 1, ext_id),
            DirEntryInput::file_chunked(b"multi_cycle.bin".to_vec(), 0o644, init_size, 1, ext_id),
            DirEntryInput::file_chunked(b"trunc_zero.bin".to_vec(), 0o644, init_size, 1, ext_id),
        ],
        cas.as_ref(),
    )
    .unwrap();

    let mnt = MountInstance::new(
        MountConfig {
            mount_id: "ch-gap".into(),
            root_shard_id: root,
            scratch_root: tmp.join("scratch"),
            read_only: false,
        },
        Arc::clone(&cas),
    )
    .unwrap();

    // Subtest A: Shrink across multiple chunks, then write past EOF in BOTH the same boundary
    // chunk (testing ensure_dirty_chunk copy-up trimming) AND a later truncated chunk.
    let (gap_ino, _) = mnt.lookup(ROOT_INO, b"gap_write.bin").unwrap();
    let shrink_a = cs_u64 + 1024;
    let same_chunk_off = cs_u64 + 8192;
    let far_chunk_off = cs_u64 * 3 + 500;
    let same_marker = b"SAME_CHUNK";
    let far_marker = b"FAR_CHUNK";
    let expected_gap_size = far_chunk_off + far_marker.len() as u64;

    mnt.setattr(gap_ino, None, Some(shrink_a), None).unwrap();
    mnt.write(gap_ino, same_chunk_off, same_marker).unwrap();
    mnt.write(gap_ino, far_chunk_off, far_marker).unwrap();

    let assert_gap = |m: &MountInstance, ino: u64, label: &str| {
        let data = m.read(ino, 0, expected_gap_size as usize + 64).unwrap();
        assert_eq!(data.len(), expected_gap_size as usize, "{label}: len");
        assert!(data[..cs].iter().all(|&b| b == 0x11), "{label}: chunk 0");
        assert!(
            data[cs..shrink_a as usize].iter().all(|&b| b == 0x22),
            "{label}: valid boundary prefix"
        );
        assert!(
            data[shrink_a as usize..same_chunk_off as usize]
                .iter()
                .all(|&b| b == 0),
            "{label}: gap before same-chunk write must be zeros"
        );
        assert_eq!(
            &data[same_chunk_off as usize..same_chunk_off as usize + same_marker.len()],
            same_marker,
            "{label}: same_marker"
        );
        assert!(
            data[same_chunk_off as usize + same_marker.len()..far_chunk_off as usize]
                .iter()
                .all(|&b| b == 0),
            "{label}: multi-chunk gap before far write must be zeros"
        );
        assert_eq!(
            &data[far_chunk_off as usize..],
            far_marker,
            "{label}: far_marker"
        );
    };
    assert_gap(&mnt, gap_ino, "live gap_write.bin");

    // Subtest B: Multiple shrink/extend cycles:
    // 16 MiB -> shrink to 5 MiB -> extend to 10 MiB -> write STALE_MID at 9 MiB ->
    // shrink to 2 MiB -> write FRESH_END past 9 MiB so the STALE_MID region stays in the gap
    // and must read back as zeros!
    let (mc_ino, _) = mnt.lookup(ROOT_INO, b"multi_cycle.bin").unwrap();
    let five_mib = 5 * 1024 * 1024u64;
    let ten_mib = 10 * 1024 * 1024u64;
    let nine_mib = 9 * 1024 * 1024u64;
    let fresh_off = nine_mib + 4096;
    let two_mib = 2 * 1024 * 1024u64;
    mnt.setattr(mc_ino, None, Some(five_mib), None).unwrap();
    mnt.setattr(mc_ino, None, Some(ten_mib), None).unwrap();
    mnt.write(mc_ino, nine_mib, b"STALE_MID").unwrap();
    mnt.setattr(mc_ino, None, Some(two_mib), None).unwrap();
    let fresh_end = b"FRESH_END";
    mnt.write(mc_ino, fresh_off, fresh_end).unwrap();
    let expected_mc_size = fresh_off + fresh_end.len() as u64;

    let assert_mc = |m: &MountInstance, ino: u64, label: &str| {
        let data = m.read(ino, 0, expected_mc_size as usize + 64).unwrap();
        assert_eq!(data.len(), expected_mc_size as usize, "{label}: len");
        assert!(
            data[..two_mib as usize].iter().all(|&b| b == 0x11),
            "{label}: prefix [0..2MiB)"
        );
        assert!(
            data[two_mib as usize..fresh_off as usize]
                .iter()
                .all(|&b| b == 0),
            "{label}: gap [2MiB..fresh_off) including former STALE_MID offset must be all zeros"
        );
        assert_eq!(&data[fresh_off as usize..], fresh_end, "{label}: fresh_end");
    };
    assert_mc(&mnt, mc_ino, "live multi_cycle.bin");

    // Verify oversized chunked truncate & write (including 2^32 * cs wraparound offset) fail
    // with EFBIG (FsError::FileTooLarge) without mutating chunk 0 or logical size!
    let max_extent_bytes =
        (merklefs_format::MAX_EXTENT_CHUNKS as u64) * (DEFAULT_CHUNK_SIZE as u64);
    let err_trunc = mnt
        .setattr(mc_ino, None, Some(max_extent_bytes + 1), None)
        .unwrap_err();
    assert_eq!(err_trunc.to_errno(), libc::EFBIG);
    let err_write = mnt.write(mc_ino, max_extent_bytes, b"X").unwrap_err();
    assert_eq!(err_write.to_errno(), libc::EFBIG);
    let wrap_off = (1u64 << 32) * (DEFAULT_CHUNK_SIZE as u64);
    let err_wrap = mnt.write(mc_ino, wrap_off, b"WRAP").unwrap_err();
    assert_eq!(err_wrap.to_errno(), libc::EFBIG);
    assert_mc(&mnt, mc_ino, "after rejected EFBIG ops");

    // Subtest C: truncate(0) on chunked file -> extend -> write past EOF.
    let (tz_ino, _) = mnt.lookup(ROOT_INO, b"trunc_zero.bin").unwrap();
    let tz_off = 5 * 1024 * 1024u64;
    let tz_marker = b"AFTER_ZERO";
    let expected_tz_size = tz_off + tz_marker.len() as u64;
    mnt.setattr(tz_ino, None, Some(0), None).unwrap();
    mnt.setattr(tz_ino, None, Some(tz_off), None).unwrap();
    mnt.write(tz_ino, tz_off, tz_marker).unwrap();

    let assert_tz = |m: &MountInstance, ino: u64, label: &str| {
        let data = m.read(ino, 0, expected_tz_size as usize + 64).unwrap();
        assert_eq!(data.len(), expected_tz_size as usize, "{label}: len");
        assert!(
            data[..tz_off as usize].iter().all(|&b| b == 0),
            "{label}: bytes before write must be zeros after truncate(0)"
        );
        assert_eq!(&data[tz_off as usize..], tz_marker, "{label}: tz_marker");
    };
    assert_tz(&mnt, tz_ino, "live trunc_zero.bin");

    // SNAPSHOT + inspect persisted sparse zero holes & chunk sizes + remount readback.
    let snap = mnt.snapshot(None).unwrap();

    let gap_ext = verify_chunked_extent_invariants(
        &cas,
        snap.new_root_shard_id,
        b"gap_write.bin",
        expected_gap_size,
    );
    assert_eq!(gap_ext.chunk_id(0), c0_id);
    assert!(gap_ext.chunk_id(2).is_zero(), "empty interior gap chunk 2 must be Hash256::ZERO");

    let mc_ext = verify_chunked_extent_invariants(
        &cas,
        snap.new_root_shard_id,
        b"multi_cycle.bin",
        expected_mc_size,
    );
    assert!(mc_ext.chunk_id(1).is_zero(), "wholly-zeroed chunk 1 must be Hash256::ZERO");

    let ro = MountInstance::new(
        MountConfig {
            mount_id: "ch-gap-ro".into(),
            root_shard_id: snap.new_root_shard_id,
            scratch_root: tmp.join("scratch"),
            read_only: true,
        },
        Arc::clone(&cas),
    )
    .unwrap();
    let (rg_ino, _) = ro.lookup(ROOT_INO, b"gap_write.bin").unwrap();
    let (rm_ino, _) = ro.lookup(ROOT_INO, b"multi_cycle.bin").unwrap();
    let (rt_ino, _) = ro.lookup(ROOT_INO, b"trunc_zero.bin").unwrap();
    assert_gap(&ro, rg_ino, "remount gap_write.bin");
    assert_mc(&ro, rm_ino, "remount multi_cycle.bin");
    assert_tz(&ro, rt_ino, "remount trunc_zero.bin");

    let _ = fs::remove_dir_all(&tmp);
}

#[test]
fn chunked_shrink_snapshot_extend_snapshot_and_concurrent_seal() {
    let tmp = temp_dir("chunked-shrink-snap-seal");
    let cas = setup_cas(&tmp);
    let cs = DEFAULT_CHUNK_SIZE as usize;
    let cs_u64 = cs as u64;
    let init_size = cs_u64 * 4; // 16 MiB

    let c0_id = cas.put_blob_bytes_local(&vec![0x11u8; cs]).unwrap();
    let c1_id = cas.put_blob_bytes_local(&vec![0x22u8; cs]).unwrap();
    let c2_id = cas.put_blob_bytes_local(&vec![0x33u8; cs]).unwrap();
    let c3_id = cas.put_blob_bytes_local(&vec![0x44u8; cs]).unwrap();
    let (ext_id, ext_bytes) =
        ExtentShardBuilder::encode(init_size, DEFAULT_CHUNK_SIZE, &[c0_id, c1_id, c2_id, c3_id])
            .unwrap();
    cas.put_extent_shard_local(ext_bytes).unwrap();

    let root = build_prolly_dir(
        &[
            DirEntryInput::file_chunked(b"two_snap.bin".to_vec(), 0o644, init_size, 1, ext_id),
            DirEntryInput::file_chunked(b"sealed.bin".to_vec(), 0o644, init_size, 1, ext_id),
        ],
        cas.as_ref(),
    )
    .unwrap();

    let mnt = MountInstance::new(
        MountConfig {
            mount_id: "ch-snap-seal".into(),
            root_shard_id: root,
            scratch_root: tmp.join("scratch"),
            read_only: false,
        },
        Arc::clone(&cas),
    )
    .unwrap();

    // Part A: Shrink -> SNAPSHOT #1 -> extend -> SNAPSHOT #2.
    let (ts_ino, _) = mnt.lookup(ROOT_INO, b"two_snap.bin").unwrap();
    let five_mib = 5 * 1024 * 1024u64;
    let twelve_mib = 12 * 1024 * 1024u64;

    mnt.setattr(ts_ino, None, Some(five_mib), None).unwrap();
    let snap1 = mnt.snapshot(None).unwrap();
    let ext1 =
        verify_chunked_extent_invariants(&cas, snap1.new_root_shard_id, b"two_snap.bin", five_mib);
    assert_eq!(ext1.chunk_count(), 2);
    assert_eq!(ext1.chunk_id(0), c0_id);
    assert_eq!(
        cas.ensure_blob(ext1.chunk_id(1)).unwrap().size(),
        1024 * 1024,
        "truncated final chunk must be trimmed to 1 MiB in CAS"
    );

    // Extend after ADVANCE_BASE promoted to the 5 MiB ExtentShard, then SNAPSHOT #2.
    mnt.setattr(ts_ino, None, Some(twelve_mib), None).unwrap();
    let live_ts = mnt.read(ts_ino, 0, twelve_mib as usize + 64).unwrap();
    assert_eq!(live_ts.len(), twelve_mib as usize);
    assert!(live_ts[..cs].iter().all(|&b| b == 0x11));
    assert!(live_ts[cs..five_mib as usize].iter().all(|&b| b == 0x22));
    assert!(live_ts[five_mib as usize..].iter().all(|&b| b == 0));

    let snap2 = mnt.snapshot(None).unwrap();
    let ext2 = verify_chunked_extent_invariants(
        &cas,
        snap2.new_root_shard_id,
        b"two_snap.bin",
        twelve_mib,
    );
    assert_eq!(ext2.chunk_count(), 3);
    assert_eq!(ext2.chunk_id(0), c0_id);
    assert_eq!(
        cas.ensure_blob(ext2.chunk_id(1)).unwrap().size(),
        cs_u64,
        "extended former-final chunk 1 must be zero-padded to full 4 MiB interior chunk"
    );
    assert!(ext2.chunk_id(2).is_zero());

    let ro2 = MountInstance::new(
        MountConfig {
            mount_id: "ch-snap2-ro".into(),
            root_shard_id: snap2.new_root_shard_id,
            scratch_root: tmp.join("scratch"),
            read_only: true,
        },
        Arc::clone(&cas),
    )
    .unwrap();
    let (r2_ino, _) = ro2.lookup(ROOT_INO, b"two_snap.bin").unwrap();
    assert_eq!(ro2.read(r2_ino, 0, twelve_mib as usize + 64).unwrap(), live_ts);

    // Part B: Shrink & extend before `seal_snapshot`, then further shrink & write while `frozen`
    // is in-flight before `materialize_snapshot` + `advance_base`.
    let (sl_ino, _) = mnt.lookup(ROOT_INO, b"sealed.bin").unwrap();
    let six_mib = 6 * 1024 * 1024u64;
    let ten_mib = 10 * 1024 * 1024u64;
    let two_mib = 2 * 1024 * 1024u64;
    let nine_mib = 9 * 1024 * 1024u64;

    mnt.setattr(sl_ino, None, Some(six_mib), None).unwrap();
    mnt.setattr(sl_ino, None, Some(ten_mib), None).unwrap();

    let frozen = mnt.seal_snapshot().unwrap();

    // Post-seal shrink + write past new EOF while `frozen` is unmaterialized!
    let post_marker = b"POST_SEAL";
    mnt.setattr(sl_ino, None, Some(two_mib), None).unwrap();
    mnt.write(sl_ino, nine_mib, post_marker).unwrap();
    let post_size = nine_mib + post_marker.len() as u64;

    let plan = materialize_snapshot(&cas, &frozen).unwrap();
    let sealed_root = plan.new_base_root;
    assert!(mnt.advance_base(plan).unwrap());

    // Sealed snapshot must contain strictly the pre-seal state (6 MiB valid + 4 MiB zeros).
    let sealed_ext =
        verify_chunked_extent_invariants(&cas, sealed_root, b"sealed.bin", ten_mib);
    assert_eq!(sealed_ext.chunk_id(0), c0_id);
    assert!(sealed_ext.chunk_id(2).is_zero());

    let ro_sealed = MountInstance::new(
        MountConfig {
            mount_id: "ch-sealed-ro".into(),
            root_shard_id: sealed_root,
            scratch_root: tmp.join("scratch"),
            read_only: true,
        },
        Arc::clone(&cas),
    )
    .unwrap();
    let (rsl_ino, _) = ro_sealed.lookup(ROOT_INO, b"sealed.bin").unwrap();
    let sealed_data = ro_sealed.read(rsl_ino, 0, ten_mib as usize + 64).unwrap();
    assert_eq!(sealed_data.len(), ten_mib as usize);
    assert!(sealed_data[..cs].iter().all(|&b| b == 0x11));
    assert!(sealed_data[cs..six_mib as usize].iter().all(|&b| b == 0x22));
    assert!(sealed_data[six_mib as usize..].iter().all(|&b| b == 0));

    // Live mount must still reflect the post-seal shrink + write (advance_base must not clobber it).
    let live_post = mnt.read(sl_ino, 0, post_size as usize + 64).unwrap();
    assert_eq!(live_post.len(), post_size as usize);
    assert!(live_post[..two_mib as usize].iter().all(|&b| b == 0x11));
    assert!(live_post[two_mib as usize..nine_mib as usize].iter().all(|&b| b == 0));
    assert_eq!(&live_post[nine_mib as usize..], post_marker);

    // Next snapshot must persist the post-seal state cleanly with chunk 1 as Hash256::ZERO.
    let snap3 = mnt.snapshot(None).unwrap();
    let ext3 = verify_chunked_extent_invariants(
        &cas,
        snap3.new_root_shard_id,
        b"sealed.bin",
        post_size,
    );
    assert!(ext3.chunk_id(1).is_zero());

    let ro3 = MountInstance::new(
        MountConfig {
            mount_id: "ch-sealed-post-ro".into(),
            root_shard_id: snap3.new_root_shard_id,
            scratch_root: tmp.join("scratch"),
            read_only: true,
        },
        Arc::clone(&cas),
    )
    .unwrap();
    let (r3_ino, _) = ro3.lookup(ROOT_INO, b"sealed.bin").unwrap();
    assert_eq!(ro3.read(r3_ino, 0, post_size as usize + 64).unwrap(), live_post);

    let _ = fs::remove_dir_all(&tmp);
}

#[test]
fn snapshot_invalid_pin_name_does_not_wedge_mount() {
    let tmp = temp_dir("snap-invalid-pin");
    let cas = setup_cas(&tmp);
    let root = build_prolly_dir(
        &[DirEntryInput::file_inline(
            b"a.txt".to_vec(),
            0o644,
            1,
            b"v0".to_vec(),
        )],
        cas.as_ref(),
    )
    .unwrap();

    let mnt = MountInstance::new(
        MountConfig {
            mount_id: "inv-pin".into(),
            root_shard_id: root,
            scratch_root: tmp.join("scratch"),
            read_only: false,
        },
        Arc::clone(&cas),
    )
    .unwrap();

    let (ino, _) = mnt.lookup(ROOT_INO, b"a.txt").unwrap();
    mnt.write(ino, 0, b"v1-edited").unwrap();

    for bad_pin in ["", "../escape", "bad/slash", ".hidden", "a..b"] {
        let err = mnt.snapshot(Some(bad_pin)).unwrap_err();
        assert!(
            matches!(err, FsError::Cas(CasError::InvalidRootName(_))),
            "expected InvalidRootName for {bad_pin:?}, got {err:?}"
        );
        assert!(
            !mnt.stats().has_frozen_snapshot,
            "invalid pin_name {bad_pin:?} must not leave a frozen snapshot wedged"
        );
    }

    // Subsequent valid snapshot must succeed cleanly and persist all edits.
    let snap = mnt.snapshot(Some("valid_pin-1")).unwrap();
    assert!(!mnt.stats().has_frozen_snapshot);
    assert_eq!(
        fs::read_to_string(tmp.join("cas/roots/valid_pin-1.root"))
            .unwrap()
            .trim(),
        snap.new_root_shard_id.to_hex()
    );

    let ro = MountInstance::new(
        MountConfig {
            mount_id: "inv-pin-ro".into(),
            root_shard_id: snap.new_root_shard_id,
            scratch_root: tmp.join("scratch"),
            read_only: true,
        },
        Arc::clone(&cas),
    )
    .unwrap();
    let (r_ino, _) = ro.lookup(ROOT_INO, b"a.txt").unwrap();
    assert_eq!(ro.read(r_ino, 0, 64).unwrap(), b"v1-edited");

    let _ = fs::remove_dir_all(&tmp);
}

struct HookedBlobFetcher {
    target_id: Hash256,
    payload: Vec<u8>,
    fail_first: AtomicBool,
    attempts: AtomicUsize,
    on_fetch: Mutex<Option<Box<dyn FnMut(usize) + Send>>>,
}

impl ObjectFetcher for HookedBlobFetcher {
    fn fetch_metadata(&self, _kind: MetaKind, id: Hash256) -> Result<Vec<u8>, CasError> {
        Err(CasError::NotFound(id))
    }

    fn fetch_payload(&self, id: Hash256, staging: &mut StagingWriter) -> Result<(), CasError> {
        if id != self.target_id {
            return Err(CasError::NotFound(id));
        }
        let attempt = self.attempts.fetch_add(1, Ordering::SeqCst) + 1;
        if let Some(cb) = self.on_fetch.lock().unwrap().as_mut() {
            cb(attempt);
        }
        if self.fail_first.swap(false, Ordering::SeqCst) {
            return Err(CasError::NotFound(id));
        }
        staging.write_all(&self.payload)?;
        Ok(())
    }
}

#[test]
fn snapshot_transient_phase2_failure_and_stale_advance_rollback_cleanly() {
    let tmp = temp_dir("snap-rollback");
    let cs = DEFAULT_CHUNK_SIZE as usize;
    let cs_u64 = cs as u64;
    let init_size = cs_u64 * 2; // 8 MiB chunked file

    // Precompute remote chunk 1's canonical Domain::Blob digest WITHOUT storing it locally!
    let c1_bytes = vec![0x22u8; cs];
    let c1_id = merklefs_format::hash_blob(&c1_bytes);

    let fetcher = Arc::new(HookedBlobFetcher {
        target_id: c1_id,
        payload: c1_bytes,
        fail_first: AtomicBool::new(true),
        attempts: AtomicUsize::new(0),
        on_fetch: Mutex::new(None),
    });
    let cas = CasStore::open(CasConfig::new(tmp.join("cas")), fetcher.clone()).unwrap();

    let c0_id = cas.put_blob_bytes_local(&vec![0x11u8; cs]).unwrap();
    let (ext_id, ext_bytes) =
        ExtentShardBuilder::encode(init_size, DEFAULT_CHUNK_SIZE, &[c0_id, c1_id]).unwrap();
    cas.put_extent_shard_local(ext_bytes).unwrap();

    let base_sub = build_prolly_dir(
        &[DirEntryInput::file_inline(
            b"old_base.txt".to_vec(),
            0o644,
            1,
            b"should-stay-masked".to_vec(),
        )],
        cas.as_ref(),
    )
    .unwrap();
    let root = build_prolly_dir(
        &[
            DirEntryInput::file_chunked(b"remote.bin".to_vec(), 0o644, init_size, 1, ext_id),
            DirEntryInput::file_inline(b"base_edit.txt".to_vec(), 0o644, 1, b"v0".to_vec()),
            DirEntryInput::dir(b"recreated".to_vec(), 0o755, 1, base_sub),
        ],
        cas.as_ref(),
    )
    .unwrap();

    let mnt = MountInstance::new(
        MountConfig {
            mount_id: "rollback".into(),
            root_shard_id: root,
            scratch_root: tmp.join("scratch"),
            read_only: false,
        },
        Arc::clone(&cas),
    )
    .unwrap();

    // Pre-seal mutations:
    // 1. Shrink chunked file mid-chunk 1 so materialize_snapshot must fetch remote `c1_id`.
    let (rem_ino, _) = mnt.lookup(ROOT_INO, b"remote.bin").unwrap();
    let shrink_size = cs_u64 + 4096;
    mnt.setattr(rem_ino, None, Some(shrink_size), None).unwrap();

    // 2. Edit base file, create pre-seal files, and recreate `recreated/` as an opaque dir.
    let (edit_ino, _) = mnt.lookup(ROOT_INO, b"base_edit.txt").unwrap();
    mnt.write(edit_ino, 0, b"v1-pre-seal").unwrap();
    let (pre_keep_ino, _) = mnt.create(ROOT_INO, b"pre_keep.txt", 0o644).unwrap();
    mnt.write(pre_keep_ino, 0, b"kept-from-pre-seal").unwrap();
    let (pre_unlinked_ino, _) = mnt.create(ROOT_INO, b"pre_unlinked.txt", 0o644).unwrap();
    mnt.write(pre_unlinked_ino, 0, b"will-be-unlinked-post-seal")
        .unwrap();

    let (old_rec_dir, _) = mnt.lookup(ROOT_INO, b"recreated").unwrap();
    mnt.unlink(old_rec_dir, b"old_base.txt").unwrap();
    mnt.rmdir(ROOT_INO, b"recreated").unwrap();
    let (new_rec_dir, _) = mnt.mkdir(ROOT_INO, b"recreated", 0o755).unwrap();
    let (pre_inner_ino, _) = mnt.create(new_rec_dir, b"pre_inner.txt", 0o644).unwrap();
    mnt.write(pre_inner_ino, 0, b"inner-pre").unwrap();

    // Inject post-seal mutations DURING Phase-2 materialization right before the transient error!
    let hook_mnt = Arc::clone(&mnt);
    *fetcher.on_fetch.lock().unwrap() = Some(Box::new(move |attempt| {
        if attempt == 1 {
            assert!(hook_mnt.stats().has_frozen_snapshot);
            // Concurrent post-seal mutations:
            hook_mnt.write(edit_ino, 0, b"v2-post-seal").unwrap();
            let (post_new, _) = hook_mnt.create(ROOT_INO, b"post_new.txt", 0o644).unwrap();
            hook_mnt.write(post_new, 0, b"created-post-seal").unwrap();
            hook_mnt.unlink(ROOT_INO, b"pre_unlinked.txt").unwrap();
            let (post_inner, _) = hook_mnt
                .create(new_rec_dir, b"post_inner.txt", 0o644)
                .unwrap();
            hook_mnt.write(post_inner, 0, b"inner-post").unwrap();
        }
    }));

    // Attempt 1: Phase-2 fails on missing remote chunk -> MUST roll back cleanly!
    let err = mnt.snapshot(Some("snap-after-retry")).unwrap_err();
    assert!(matches!(err, FsError::Cas(CasError::NotFound(_))));
    assert!(
        !mnt.stats().has_frozen_snapshot,
        "failed snapshot must clear frozen state"
    );
    // Verify no leaked frozen snapshot scratch clones remain on disk.
    let mut leaked_snap_clones = Vec::new();
    for entry in fs::read_dir(tmp.join("scratch")).unwrap() {
        let dir = entry.unwrap().path();
        if dir.is_dir() {
            for f in fs::read_dir(&dir).unwrap() {
                let name = f.unwrap().file_name().to_string_lossy().into_owned();
                if name.starts_with("snap-") || name.starts_with("snapc-") {
                    leaked_snap_clones.push(name);
                }
            }
        }
    }
    assert!(
        leaked_snap_clones.is_empty(),
        "failed snapshot leaked frozen scratch clones: {leaked_snap_clones:?}"
    );

    // Live mount must preserve BOTH pre-seal and post-seal mutations without resurrecting unlinked files!
    assert_eq!(mnt.read(edit_ino, 0, 64).unwrap(), b"v2-post-seal");
    assert_eq!(
        mnt.read(pre_keep_ino, 0, 64).unwrap(),
        b"kept-from-pre-seal"
    );
    assert!(matches!(
        mnt.lookup(ROOT_INO, b"pre_unlinked.txt"),
        Err(FsError::NotFound)
    ));
    let (post_new_ino, _) = mnt.lookup(ROOT_INO, b"post_new.txt").unwrap();
    assert_eq!(
        mnt.read(post_new_ino, 0, 64).unwrap(),
        b"created-post-seal"
    );
    assert!(matches!(
        mnt.lookup(new_rec_dir, b"old_base.txt"),
        Err(FsError::NotFound)
    ));
    assert_eq!(mnt.read(pre_inner_ino, 0, 64).unwrap(), b"inner-pre");
    let (post_inner_ino, _) = mnt.lookup(new_rec_dir, b"post_inner.txt").unwrap();
    assert_eq!(mnt.read(post_inner_ino, 0, 64).unwrap(), b"inner-post");

    // Attempt 2: Transient error cleared -> snapshot succeeds with ALL data intact!
    let snap = mnt.snapshot(Some("snap-after-retry")).unwrap();
    assert!(!mnt.stats().has_frozen_snapshot);
    assert_eq!(
        fs::read_to_string(tmp.join("cas/roots/snap-after-retry.root"))
            .unwrap()
            .trim(),
        snap.new_root_shard_id.to_hex()
    );

    let ro = MountInstance::new(
        MountConfig {
            mount_id: "rollback-ro".into(),
            root_shard_id: snap.new_root_shard_id,
            scratch_root: tmp.join("scratch"),
            read_only: true,
        },
        Arc::clone(&cas),
    )
    .unwrap();
    let (r_edit, _) = ro.lookup(ROOT_INO, b"base_edit.txt").unwrap();
    assert_eq!(ro.read(r_edit, 0, 64).unwrap(), b"v2-post-seal");
    let (r_keep, _) = ro.lookup(ROOT_INO, b"pre_keep.txt").unwrap();
    assert_eq!(ro.read(r_keep, 0, 64).unwrap(), b"kept-from-pre-seal");
    let (r_post, _) = ro.lookup(ROOT_INO, b"post_new.txt").unwrap();
    assert_eq!(ro.read(r_post, 0, 64).unwrap(), b"created-post-seal");
    assert!(matches!(
        ro.lookup(ROOT_INO, b"pre_unlinked.txt"),
        Err(FsError::NotFound)
    ));
    let (r_rec, _) = ro.lookup(ROOT_INO, b"recreated").unwrap();
    assert!(matches!(
        ro.lookup(r_rec, b"old_base.txt"),
        Err(FsError::NotFound)
    ));
    let (r_pi, _) = ro.lookup(r_rec, b"pre_inner.txt").unwrap();
    assert_eq!(ro.read(r_pi, 0, 64).unwrap(), b"inner-pre");
    let (r_po, _) = ro.lookup(r_rec, b"post_inner.txt").unwrap();
    assert_eq!(ro.read(r_po, 0, 64).unwrap(), b"inner-post");
    let (r_rem, r_rem_attrs) = ro.lookup(ROOT_INO, b"remote.bin").unwrap();
    assert_eq!(r_rem_attrs.size, shrink_size);
    assert_eq!(ro.read(r_rem, cs_u64, 4096).unwrap(), vec![0x22u8; 4096]);

    // Part B: Verify `snapshot()` returns Err(Busy) when `advance_base` returns Ok(false)
    // (e.g. if the sealed snapshot was aborted concurrently before `advance_base` ran).
    let c2_bytes = vec![0x33u8; cs];
    let c2_id = merklefs_format::hash_blob(&c2_bytes);
    let fetcher2 = Arc::new(HookedBlobFetcher {
        target_id: c2_id,
        payload: c2_bytes,
        fail_first: AtomicBool::new(false),
        attempts: AtomicUsize::new(0),
        on_fetch: Mutex::new(None),
    });
    let cas2 = CasStore::open(CasConfig::new(tmp.join("cas2")), fetcher2.clone()).unwrap();
    let c0_2 = cas2.put_blob_bytes_local(&vec![0x11u8; cs]).unwrap();
    let (ext2_id, ext2_bytes) =
        ExtentShardBuilder::encode(init_size, DEFAULT_CHUNK_SIZE, &[c0_2, c2_id]).unwrap();
    cas2.put_extent_shard_local(ext2_bytes).unwrap();
    let root2 = build_prolly_dir(
        &[DirEntryInput::file_chunked(
            b"stale_adv.bin".to_vec(),
            0o644,
            init_size,
            1,
            ext2_id,
        )],
        cas2.as_ref(),
    )
    .unwrap();
    let mnt2 = MountInstance::new(
        MountConfig {
            mount_id: "stale-adv".into(),
            root_shard_id: root2,
            scratch_root: tmp.join("scratch"),
            read_only: false,
        },
        Arc::clone(&cas2),
    )
    .unwrap();
    let (sa_ino, _) = mnt2.lookup(ROOT_INO, b"stale_adv.bin").unwrap();
    mnt2.setattr(sa_ino, None, Some(cs_u64 + 8192), None)
        .unwrap();
    let hook_mnt2 = Arc::clone(&mnt2);
    *fetcher2.on_fetch.lock().unwrap() = Some(Box::new(move |attempt| {
        if attempt == 1 {
            // Abort frozen_gen=1 mid-snapshot so `advance_base` returns Ok(false)!
            assert!(hook_mnt2.abort_snapshot(1));
        }
    }));

    let busy_err = mnt2.snapshot(None).unwrap_err();
    assert!(
        matches!(busy_err, FsError::Busy(_)),
        "expected Busy when advance_base returns Ok(false), got {busy_err:?}"
    );
    assert!(!mnt2.stats().has_frozen_snapshot);
    // Next snapshot must succeed with the rolled-back truncation intact.
    let recovered = mnt2.snapshot(None).unwrap();
    let ro2 = MountInstance::new(
        MountConfig {
            mount_id: "stale-adv-ro".into(),
            root_shard_id: recovered.new_root_shard_id,
            scratch_root: tmp.join("scratch"),
            read_only: true,
        },
        Arc::clone(&cas2),
    )
    .unwrap();
    let (_, r_attrs) = ro2.lookup(ROOT_INO, b"stale_adv.bin").unwrap();
    assert_eq!(r_attrs.size, cs_u64 + 8192);

    let _ = fs::remove_dir_all(&tmp);
}

#[test]
fn post_seal_dir_rename_does_not_rollback_pre_seal_edits_on_next_snapshot() {
    let tmp = temp_dir("post-seal-dir-rename");
    let cas = setup_cas(&tmp);

    let sub_shard = build_prolly_dir(
        &[DirEntryInput::file_inline(
            b"deep.txt".to_vec(),
            0o644,
            1,
            b"deep-v0".to_vec(),
        )],
        cas.as_ref(),
    )
    .unwrap();
    let dir_a_shard = build_prolly_dir(
        &[
            DirEntryInput::file_inline(b"file.txt".to_vec(), 0o644, 1, b"v0".to_vec()),
            DirEntryInput::dir(b"sub".to_vec(), 0o755, 1, sub_shard),
        ],
        cas.as_ref(),
    )
    .unwrap();
    let root = build_prolly_dir(
        &[DirEntryInput::dir(b"dirA".to_vec(), 0o755, 1, dir_a_shard)],
        cas.as_ref(),
    )
    .unwrap();

    let mnt = MountInstance::new(
        MountConfig {
            mount_id: "post-seal-ren".into(),
            root_shard_id: root,
            scratch_root: tmp.join("scratch"),
            read_only: false,
        },
        Arc::clone(&cas),
    )
    .unwrap();

    // Pre-seal edits inside dirA and dirA/sub.
    let (dir_a, _) = mnt.lookup(ROOT_INO, b"dirA").unwrap();
    let (file_ino, _) = mnt.lookup(dir_a, b"file.txt").unwrap();
    mnt.write(file_ino, 0, b"v1-pre-seal").unwrap();
    let (added_ino, _) = mnt.create(dir_a, b"added.txt", 0o644).unwrap();
    mnt.write(added_ino, 0, b"added-pre-seal").unwrap();
    let (sub_ino, _) = mnt.lookup(dir_a, b"sub").unwrap();
    let (deep_ino, _) = mnt.lookup(sub_ino, b"deep.txt").unwrap();
    mnt.write(deep_ino, 0, b"deep-v1-pre-seal").unwrap();

    // Phase 1: seal snapshot 1.
    let frozen = mnt.seal_snapshot().unwrap();

    // Post-seal directory renames BEFORE advance_base!
    // At this moment, `dir_a` and `sub_ino` still hold their pre-rebase `base_shard`s.
    mnt.rename(ROOT_INO, b"dirA", ROOT_INO, b"dirB").unwrap();
    mnt.rename(dir_a, b"sub", ROOT_INO, b"moved_sub").unwrap();

    // Phase 2 & 3: materialize & commit snapshot 1.
    let plan = materialize_snapshot(&cas, &frozen).unwrap();
    let snap1_root = plan.new_base_root;
    assert!(mnt.advance_base(plan).unwrap());

    // Snapshot 1 must contain pre-seal paths and edits.
    let ro1 = MountInstance::new(
        MountConfig {
            mount_id: "ren-ro1".into(),
            root_shard_id: snap1_root,
            scratch_root: tmp.join("scratch"),
            read_only: true,
        },
        Arc::clone(&cas),
    )
    .unwrap();
    let (r1_a, _) = ro1.lookup(ROOT_INO, b"dirA").unwrap();
    let (r1_f, _) = ro1.lookup(r1_a, b"file.txt").unwrap();
    assert_eq!(ro1.read(r1_f, 0, 64).unwrap(), b"v1-pre-seal");
    let (r1_add, _) = ro1.lookup(r1_a, b"added.txt").unwrap();
    assert_eq!(ro1.read(r1_add, 0, 64).unwrap(), b"added-pre-seal");
    let (r1_sub, _) = ro1.lookup(r1_a, b"sub").unwrap();
    let (r1_deep, _) = ro1.lookup(r1_sub, b"deep.txt").unwrap();
    assert_eq!(ro1.read(r1_deep, 0, 64).unwrap(), b"deep-v1-pre-seal");
    assert!(matches!(
        ro1.lookup(ROOT_INO, b"dirB"),
        Err(FsError::NotFound)
    ));

    // With ZERO further edits inside `dirB` or `moved_sub`, take snapshot 2 + remount!
    let snap2 = mnt.snapshot(None).unwrap();
    let ro2 = MountInstance::new(
        MountConfig {
            mount_id: "ren-ro2".into(),
            root_shard_id: snap2.new_root_shard_id,
            scratch_root: tmp.join("scratch"),
            read_only: true,
        },
        Arc::clone(&cas),
    )
    .unwrap();
    assert!(matches!(
        ro2.lookup(ROOT_INO, b"dirA"),
        Err(FsError::NotFound)
    ));
    let (r2_b, _) = ro2.lookup(ROOT_INO, b"dirB").unwrap();
    let (r2_f, _) = ro2.lookup(r2_b, b"file.txt").unwrap();
    assert_eq!(
        ro2.read(r2_f, 0, 64).unwrap(),
        b"v1-pre-seal",
        "dirB/file.txt must NOT roll back to pre-rebase v0!"
    );
    let (r2_add, _) = ro2.lookup(r2_b, b"added.txt").unwrap();
    assert_eq!(
        ro2.read(r2_add, 0, 64).unwrap(),
        b"added-pre-seal",
        "dirB/added.txt must NOT vanish on snapshot 2!"
    );
    assert!(matches!(ro2.lookup(r2_b, b"sub"), Err(FsError::NotFound)));

    let (r2_moved, _) = ro2.lookup(ROOT_INO, b"moved_sub").unwrap();
    let (r2_deep, _) = ro2.lookup(r2_moved, b"deep.txt").unwrap();
    assert_eq!(
        ro2.read(r2_deep, 0, 64).unwrap(),
        b"deep-v1-pre-seal",
        "moved_sub/deep.txt must NOT roll back to pre-rebase deep-v0!"
    );

    let _ = fs::remove_dir_all(&tmp);
}

#[test]
fn concurrent_unlink_rmdir_rename_swap_subtree_prevent_toctou_corruption() {
    let tmp = temp_dir("conc-ns-toctou");
    let cas = setup_cas(&tmp);
    let root = build_prolly_dir(&[], cas.as_ref()).unwrap();
    let mnt = MountInstance::new(
        MountConfig {
            mount_id: "ns-toctou".into(),
            root_shard_id: root,
            scratch_root: tmp.join("scratch"),
            read_only: false,
        },
        Arc::clone(&cas),
    )
    .unwrap();

    // 1. Race `unlink(ROOT, "slot")` vs `rename(ROOT, "slot", ROOT, "saved")`:
    //    Exactly one must win; `unlink` must NEVER mark a moved inode unlinked!
    for round in 0..80u32 {
        let payload = format!("round-{round}").into_bytes();
        let (ino, _) = mnt.create(ROOT_INO, b"slot", 0o644).unwrap();
        mnt.write(ino, 0, &payload).unwrap();

        let barrier = Arc::new(Barrier::new(2));
        let m1 = Arc::clone(&mnt);
        let b1 = Arc::clone(&barrier);
        let t_unlink = thread::spawn(move || {
            b1.wait();
            m1.unlink(ROOT_INO, b"slot")
        });
        let m2 = Arc::clone(&mnt);
        let b2 = Arc::clone(&barrier);
        let t_rename = thread::spawn(move || {
            b2.wait();
            m2.rename(ROOT_INO, b"slot", ROOT_INO, b"saved")
        });

        let r_unlink = t_unlink.join().unwrap();
        let r_rename = t_rename.join().unwrap();
        assert_ne!(
            r_unlink.is_ok(),
            r_rename.is_ok(),
            "round {round}: unlink ({r_unlink:?}) and rename ({r_rename:?}) must be mutually exclusive"
        );
        if r_rename.is_ok() {
            assert!(matches!(r_unlink, Err(FsError::NotFound)));
            let (saved_ino, _) = mnt.lookup(ROOT_INO, b"saved").unwrap();
            assert_eq!(saved_ino, ino);
            assert_eq!(mnt.read(saved_ino, 0, 64).unwrap(), payload);
            mnt.unlink(ROOT_INO, b"saved").unwrap();
        } else {
            assert!(matches!(r_rename, Err(FsError::NotFound)));
            assert!(matches!(
                mnt.lookup(ROOT_INO, b"saved"),
                Err(FsError::NotFound)
            ));
        }
    }

    // 2. Race `rmdir(ROOT, "rdir")` vs `create(rdir, "child")` on BOTH newly-created opaque
    //    directories AND base-shard-backed directories (exercising CAS ProllyCursor scan + token revalidation):
    //    NEVER allow both to succeed (no non-empty rmdir, no create into unlinked dir).
    for round in 0..80u32 {
        let dir_ino = if round % 4 == 0 {
            // Base-shard-backed dir: seed a file, snapshot so `rdir` has `base_shard = Some(...)`,
            // then unlink the seed file so `rdir` is empty only after applying the whiteout.
            let (d, _) = mnt.mkdir(ROOT_INO, b"rdir", 0o755).unwrap();
            let (seed, _) = mnt.create(d, b"seed", 0o644).unwrap();
            mnt.write(seed, 0, b"x").unwrap();
            mnt.snapshot(None).unwrap();
            mnt.unlink(d, b"seed").unwrap();
            d
        } else {
            mnt.mkdir(ROOT_INO, b"rdir", 0o755).unwrap().0
        };
        // Pin nlookup so if rmdir wins, the inode remains in `inodes` with `unlinked = true`.
        mnt.inc_lookup(dir_ino);

        let barrier = Arc::new(Barrier::new(2));
        let m1 = Arc::clone(&mnt);
        let b1 = Arc::clone(&barrier);
        let t_rmdir = thread::spawn(move || {
            b1.wait();
            m1.rmdir(ROOT_INO, b"rdir")
        });
        let m2 = Arc::clone(&mnt);
        let b2 = Arc::clone(&barrier);
        let t_create = thread::spawn(move || {
            b2.wait();
            m2.create(dir_ino, b"child", 0o644)
        });

        let r_rmdir = t_rmdir.join().unwrap();
        let r_create = t_create.join().unwrap();
        assert_ne!(
            r_rmdir.is_ok(),
            r_create.is_ok(),
            "round {round}: rmdir ({r_rmdir:?}) and create ({r_create:?}) must be mutually exclusive"
        );
        if r_create.is_ok() {
            assert!(matches!(r_rmdir, Err(FsError::NotEmpty)));
            assert!(mnt.lookup(dir_ino, b"child").is_ok());
            mnt.unlink(dir_ino, b"child").unwrap();
            mnt.rmdir(ROOT_INO, b"rdir").unwrap();
        } else {
            assert!(matches!(r_create, Err(FsError::NotFound)));
            assert!(matches!(
                mnt.lookup(ROOT_INO, b"rdir"),
                Err(FsError::NotFound)
            ));
        }
        mnt.forget(dir_ino, 1);
    }

    // 3. Race opposite directory renames attempting to create a cycle (`a -> c/d/a` vs `c -> a/b/c`):
    //    At most one can succeed; the other MUST fail with InvalidArg (cycle rejection).
    for round in 0..80u32 {
        let (a_ino, _) = mnt.mkdir(ROOT_INO, b"a", 0o755).unwrap();
        let (b_ino, _) = mnt.mkdir(a_ino, b"b", 0o755).unwrap();
        let (c_ino, _) = mnt.mkdir(ROOT_INO, b"c", 0o755).unwrap();
        let (d_ino, _) = mnt.mkdir(c_ino, b"d", 0o755).unwrap();

        let barrier = Arc::new(Barrier::new(2));
        let m1 = Arc::clone(&mnt);
        let b1 = Arc::clone(&barrier);
        let t1 = thread::spawn(move || {
            b1.wait();
            m1.rename(ROOT_INO, b"a", d_ino, b"a")
        });
        let m2 = Arc::clone(&mnt);
        let b2 = Arc::clone(&barrier);
        let t2 = thread::spawn(move || {
            b2.wait();
            m2.rename(ROOT_INO, b"c", b_ino, b"c")
        });

        let r1 = t1.join().unwrap();
        let r2 = t2.join().unwrap();
        assert!(
            !(r1.is_ok() && r2.is_ok()),
            "round {round}: concurrent opposite renames created a cycle!"
        );
        assert!(
            r1.is_ok() || r2.is_ok(),
            "round {round}: one of the two renames should succeed (r1={r1:?}, r2={r2:?})"
        );
        if r1.is_ok() {
            assert!(matches!(r2, Err(FsError::InvalidArg(_))));
            mnt.rmdir(a_ino, b"b").unwrap();
            mnt.rmdir(d_ino, b"a").unwrap();
            mnt.rmdir(c_ino, b"d").unwrap();
            mnt.rmdir(ROOT_INO, b"c").unwrap();
        } else {
            assert!(matches!(r1, Err(FsError::InvalidArg(_))));
            mnt.rmdir(c_ino, b"d").unwrap();
            mnt.rmdir(b_ino, b"c").unwrap();
            mnt.rmdir(a_ino, b"b").unwrap();
            mnt.rmdir(ROOT_INO, b"a").unwrap();
        }
    }

    // 4. Race `swap_subtree(&["parent", "target"], fresh)` against `rename(parent, "target", ROOT, "rescued")`:
    //    Pre-create `ROOT/rescued` as a file so if `swap_subtree` wins first (making `target` a dir),
    //    `rename` fails `NotDir`; if `rename` wins first, `swap_subtree` must NEVER unlink `rescued`!
    let fresh_shard = build_prolly_dir(
        &[DirEntryInput::file_inline(
            b"swapped.txt".to_vec(),
            0o644,
            1,
            b"fresh".to_vec(),
        )],
        cas.as_ref(),
    )
    .unwrap();
    for round in 0..60u32 {
        let (parent_ino, _) = mnt.mkdir(ROOT_INO, b"parent", 0o755).unwrap();
        let (target_ino, _) = mnt.create(parent_ino, b"target", 0o644).unwrap();
        let payload = format!("rescue-{round}").into_bytes();
        mnt.write(target_ino, 0, &payload).unwrap();
        let (sentinel_ino, _) = mnt.create(ROOT_INO, b"rescued", 0o644).unwrap();
        mnt.write(sentinel_ino, 0, b"sentinel").unwrap();

        let barrier = Arc::new(Barrier::new(2));
        let m1 = Arc::clone(&mnt);
        let b1 = Arc::clone(&barrier);
        let t_swap = thread::spawn(move || {
            b1.wait();
            m1.swap_subtree(&[b"parent", b"target"], fresh_shard)
        });
        let m2 = Arc::clone(&mnt);
        let b2 = Arc::clone(&barrier);
        let t_rescue = thread::spawn(move || {
            b2.wait();
            m2.rename(parent_ino, b"target", ROOT_INO, b"rescued")
        });

        let r_swap = t_swap.join().unwrap();
        let r_rescue = t_rescue.join().unwrap();
        assert!(r_swap.is_ok(), "round {round}: swap_subtree failed: {r_swap:?}");
        let (swapped_dir, _) = mnt.lookup(parent_ino, b"target").unwrap();
        let (swapped_f, _) = mnt.lookup(swapped_dir, b"swapped.txt").unwrap();
        assert_eq!(mnt.read(swapped_f, 0, 16).unwrap(), b"fresh");

        if r_rescue.is_ok() {
            let (rescued_ino, _) = mnt.lookup(ROOT_INO, b"rescued").unwrap();
            assert_eq!(rescued_ino, target_ino);
            assert_eq!(mnt.read(rescued_ino, 0, 64).unwrap(), payload);
            // Verify rescued file survives a snapshot (was not marked unlinked by swap_subtree!).
            if round % 15 == 0 {
                let snap = mnt.snapshot(None).unwrap();
                let ro = MountInstance::new(
                    MountConfig {
                        mount_id: format!("rescue-ro-{round}"),
                        root_shard_id: snap.new_root_shard_id,
                        scratch_root: tmp.join("scratch"),
                        read_only: true,
                    },
                    Arc::clone(&cas),
                )
                .unwrap();
                let (r_ino, _) = ro.lookup(ROOT_INO, b"rescued").unwrap();
                assert_eq!(ro.read(r_ino, 0, 64).unwrap(), payload);
            }
        } else {
            assert!(matches!(r_rescue, Err(FsError::NotDir | FsError::NotFound)));
            let (rescued_ino, _) = mnt.lookup(ROOT_INO, b"rescued").unwrap();
            assert_eq!(mnt.read(rescued_ino, 0, 64).unwrap(), b"sentinel");
        }

        // Clean up for next round.
        mnt.unlink(ROOT_INO, b"rescued").unwrap();
        mnt.unlink(swapped_dir, b"swapped.txt").unwrap();
        mnt.rmdir(parent_ino, b"target").unwrap();
        mnt.rmdir(ROOT_INO, b"parent").unwrap();
    }

    // 5. Race `swap_subtree(&["pdir", "leaf"], fresh)` against `rename(ROOT, "pdir", ROOT, "pdir_moved")`:
    //    If `swap_subtree` sees `pdir` gone, it returns NotFound without mutating `pdir_moved`.
    for round in 0..40u32 {
        let (pdir_ino, _) = mnt.mkdir(ROOT_INO, b"pdir", 0o755).unwrap();

        let barrier = Arc::new(Barrier::new(2));
        let m1 = Arc::clone(&mnt);
        let b1 = Arc::clone(&barrier);
        let t_swap = thread::spawn(move || {
            b1.wait();
            m1.swap_subtree(&[b"pdir", b"leaf"], fresh_shard)
        });
        let m2 = Arc::clone(&mnt);
        let b2 = Arc::clone(&barrier);
        let t_move = thread::spawn(move || {
            b2.wait();
            m2.rename(ROOT_INO, b"pdir", ROOT_INO, b"pdir_moved")
        });

        let r_swap = t_swap.join().unwrap();
        t_move.join().unwrap().unwrap();
        let (moved_ino, _) = mnt.lookup(ROOT_INO, b"pdir_moved").unwrap();
        assert_eq!(moved_ino, pdir_ino);
        match r_swap {
            Ok(_) => {
                // Swap happened before rename; `pdir_moved/leaf` must exist with fresh_shard.
                let (leaf_dir, _) = mnt.lookup(moved_ino, b"leaf").unwrap();
                mnt.unlink(leaf_dir, b"swapped.txt").unwrap();
                mnt.rmdir(moved_ino, b"leaf").unwrap();
            }
            Err(FsError::NotFound) => {
                // Rename happened first; `pdir_moved` must remain empty.
                assert!(matches!(
                    mnt.lookup(moved_ino, b"leaf"),
                    Err(FsError::NotFound)
                ));
            }
            Err(e) => panic!("round {round}: unexpected swap_subtree error: {e:?}"),
        }
        mnt.rmdir(ROOT_INO, b"pdir_moved").unwrap();
    }

    // Final snapshot must succeed cleanly after all races.
    let final_snap = mnt.snapshot(None).unwrap();
    assert!(!mnt.stats().has_frozen_snapshot);
    let _ = final_snap;

    let _ = fs::remove_dir_all(&tmp);
}

#[test]
fn fsync_syncs_scratch_chunked_and_base_files() {
    let tmp = temp_dir("fsync-unit");
    let cas = CasStore::open(CasConfig::new(tmp.join("cas")), Arc::new(NoopFetcher)).unwrap();

    let blob_data = vec![0x42u8; 32 * 1024];
    let blob_id = cas.put_blob_bytes_local(&blob_data).unwrap();

    let cs = DEFAULT_CHUNK_SIZE as usize;
    let c0 = cas.put_blob_bytes_local(&vec![0xAAu8; cs]).unwrap();
    let c1 = cas.put_blob_bytes_local(&vec![0xBBu8; cs]).unwrap();
    let chunked_size = (cs as u64) * 2;
    let (ext_id, ext_bytes) =
        ExtentShardBuilder::encode(chunked_size, DEFAULT_CHUNK_SIZE, &[c0, c1]).unwrap();
    cas.put_extent_shard_local(ext_bytes).unwrap();

    let root = build_prolly_dir(
        &[
            DirEntryInput::file_inline(b"inline.txt".to_vec(), 0o644, 1, b"hi".to_vec()),
            DirEntryInput::file_blob(
                b"blob.bin".to_vec(),
                0o644,
                blob_data.len() as u64,
                1,
                blob_id,
            ),
            DirEntryInput::file_chunked(b"chunked.bin".to_vec(), 0o644, chunked_size, 1, ext_id),
        ],
        cas.as_ref(),
    )
    .unwrap();

    let mnt = MountInstance::new(
        MountConfig {
            mount_id: "fsync-unit".into(),
            root_shard_id: root,
            scratch_root: tmp.join("scratch"),
            read_only: false,
        },
        Arc::clone(&cas),
    )
    .unwrap();

    let (inline_ino, _) = mnt.lookup(ROOT_INO, b"inline.txt").unwrap();
    let (blob_ino, _) = mnt.lookup(ROOT_INO, b"blob.bin").unwrap();
    let (chunked_ino, _) = mnt.lookup(ROOT_INO, b"chunked.bin").unwrap();

    // Immutable base files succeed without error.
    mnt.fsync(inline_ino, true).unwrap();
    mnt.fsync(inline_ino, false).unwrap();
    mnt.fsync(blob_ino, true).unwrap();
    mnt.fsync(blob_ino, false).unwrap();
    mnt.fsync(chunked_ino, true).unwrap();
    mnt.fsync(chunked_ino, false).unwrap();

    // CoW regular file (DirtyScratch) syncs cleanly.
    mnt.write(blob_ino, 0, b"dirty-scratch-data").unwrap();
    mnt.fsync(blob_ino, true).unwrap();
    mnt.fsync(blob_ino, false).unwrap();

    // Dirty chunked file (dirty_chunks across two chunks) syncs cleanly.
    mnt.write(chunked_ino, 0, b"chunk0-dirty").unwrap();
    mnt.write(chunked_ino, cs as u64, b"chunk1-dirty").unwrap();
    mnt.fsync(chunked_ino, true).unwrap();
    mnt.fsync(chunked_ino, false).unwrap();

    // Unknown inode returns NotFound.
    assert!(matches!(mnt.fsync(999_999, false), Err(FsError::NotFound)));

    let _ = fs::remove_dir_all(&tmp);
}

#[test]
fn try_open_handle_local_only_revalidates_base_blob_under_write_lock() {
    use merklefs_fs::OpenFileBacking;
    use std::sync::Barrier;

    let tmp = temp_dir("local-open-race");
    let cas = CasStore::open(CasConfig::new(tmp.join("cas")), Arc::new(NoopFetcher)).unwrap();
    let payload = vec![0x5Au8; 32 * 1024];
    let blob_id = cas.put_blob_bytes_local(&payload).unwrap();

    for round in 0..40u32 {
        let root = build_prolly_dir(
            &[DirEntryInput::file_blob(
                b"race.bin".to_vec(),
                0o644,
                payload.len() as u64,
                1,
                blob_id,
            )],
            cas.as_ref(),
        )
        .unwrap();
        let mnt = MountInstance::new(
            MountConfig {
                mount_id: format!("open-race-{round}"),
                root_shard_id: root,
                scratch_root: tmp.join("scratch"),
                read_only: false,
            },
            Arc::clone(&cas),
        )
        .unwrap();
        let (ino, _) = mnt.lookup(ROOT_INO, b"race.bin").unwrap();

        let barrier = Arc::new(Barrier::new(2));
        let m1 = Arc::clone(&mnt);
        let b1 = Arc::clone(&barrier);
        let t_write = thread::spawn(move || {
            b1.wait();
            m1.write(ino, 0, b"COW_NOW!").unwrap();
        });
        let m2 = Arc::clone(&mnt);
        let b2 = Arc::clone(&barrier);
        let t_open = thread::spawn(move || {
            b2.wait();
            if let Some(backing) = m2.try_open_handle_local_only(ino, false, false).unwrap() {
                drop(backing);
                m2.release_handle(ino);
            }
        });
        t_write.join().unwrap();
        t_open.join().unwrap();

        // After CoW completed, try_open_handle_local_only MUST NOT return CasBlob!
        let post = mnt.try_open_handle_local_only(ino, false, false).unwrap();
        match post {
            Some(OpenFileBacking::DirtyScratch { .. }) => mnt.release_handle(ino),
            None => {}
            Some(OpenFileBacking::CasBlob { .. }) => {
                mnt.release_handle(ino);
                panic!("round {round}: try_open_handle_local_only returned stale CasBlob after CoW");
            }
            Some(_) => mnt.release_handle(ino),
        }
    }

    let _ = fs::remove_dir_all(&tmp);
}

#[test]
fn ingest_dir_and_ingest_dir_fd_preserve_symlinks_and_reject_symlink_root() {
    use std::os::fd::AsFd;
    use std::os::unix::fs::symlink;

    let tmp = temp_dir("ingest-confinement");
    let external = tmp.join("external");
    let src = tmp.join("src");
    fs::create_dir_all(&external).unwrap();
    fs::create_dir_all(src.join("nested")).unwrap();

    fs::write(external.join("secret.txt"), b"DO_NOT_INGEST_OUTSIDE").unwrap();
    fs::write(src.join("ok.txt"), b"inside-ok").unwrap();
    symlink(external.join("secret.txt"), src.join("link_to_file")).unwrap();
    symlink(&external, src.join("link_to_dir")).unwrap();
    symlink("/nonexistent/dangling", src.join("nested/dangling")).unwrap();

    let cas = setup_cas(&tmp);

    // 1. Symlinked top-level root MUST be rejected by `ingest_dir` (O_DIRECTORY|O_NOFOLLOW -> ELOOP or ENOTDIR).
    let root_link = tmp.join("src_symlink");
    symlink(&src, &root_link).unwrap();
    let err = ingest_dir(&cas, &root_link).unwrap_err();
    assert!(
        matches!(err, FsError::NotDir)
            || matches!(err, FsError::Io(ref e) if e.raw_os_error() == Some(libc::ELOOP)),
        "expected NotDir or ELOOP for symlinked root, got {err:?}"
    );

    // 2. Non-directory file MUST be rejected with FsError::NotDir by both ingest_dir and ingest_dir_fd.
    assert!(matches!(
        ingest_dir(&cas, &src.join("ok.txt")),
        Err(FsError::NotDir)
    ));
    let reg_file = fs::File::open(src.join("ok.txt")).unwrap();
    assert!(matches!(
        ingest_dir_fd(&cas, reg_file.as_fd()),
        Err(FsError::NotDir)
    ));

    // 3. Both `ingest_dir` and `ingest_dir_fd` MUST produce the exact same canonical root,
    //    preserving every symlink as EntryKind::Symlink without following into `external/`.
    let rep_path = ingest_dir(&cas, &src).unwrap();
    let dir_file = fs::File::open(&src).unwrap();
    let rep_fd = ingest_dir_fd(&cas, dir_file.as_fd()).unwrap();
    assert_eq!(rep_path.root_shard_id, rep_fd.root_shard_id);
    assert_eq!(rep_fd.dirs, 2, "must not descend into symlinked external dir");
    assert_eq!(rep_fd.files_inline, 1, "must not follow symlinked external file");
    assert_eq!(rep_fd.symlinks, 3);

    for (name, expected_target) in [
        (b"link_to_file".as_slice(), external.join("secret.txt").to_string_lossy().into_owned()),
        (b"link_to_dir".as_slice(), external.to_string_lossy().into_owned()),
    ] {
        let (leaf, idx) = lookup_prolly_dir(rep_fd.root_shard_id, name, cas.as_ref())
            .unwrap()
            .expect("symlink entry missing");
        let e = leaf.entry(idx);
        assert_eq!(e.kind, merklefs_format::EntryKind::Symlink);
        assert_eq!(e.inline_data, Some(expected_target.as_bytes()));
    }

    let (nested_leaf, nested_idx) = lookup_prolly_dir(rep_fd.root_shard_id, b"nested", cas.as_ref())
        .unwrap()
        .expect("nested dir missing");
    let nested_id = nested_leaf.entry(nested_idx).target_id;
    let (d_leaf, d_idx) = lookup_prolly_dir(nested_id, b"dangling", cas.as_ref())
        .unwrap()
        .expect("dangling symlink missing");
    let d = d_leaf.entry(d_idx);
    assert_eq!(d.kind, merklefs_format::EntryKind::Symlink);
    assert_eq!(d.inline_data, Some(b"/nonexistent/dangling".as_slice()));

    let _ = fs::remove_dir_all(&tmp);
}

#[test]
fn aborted_snapshot_never_overwrites_newer_named_pin() {
    use merklefs_cas::{CasError, MetaKind, ObjectFetcher, StagingWriter};
    use std::io::{Read, Write};
    use std::sync::{Condvar, Mutex};

    struct PauseOnceBlobFetcher {
        backing: Arc<CasStore>,
        pause_blob: Hash256,
        state: Mutex<(bool, bool, bool)>, // (triggered, entered, released)
        cv: Condvar,
    }

    impl ObjectFetcher for PauseOnceBlobFetcher {
        fn fetch_metadata(&self, kind: MetaKind, id: Hash256) -> Result<Vec<u8>, CasError> {
            match kind {
                MetaKind::DirShard => Ok(self.backing.ensure_dir_shard(id)?.as_bytes().to_vec()),
                MetaKind::ExtentShard => {
                    let path = self.backing.object_path(merklefs_cas::ObjectKind::ExtentShard, id);
                    self.backing.ensure_extent_shard(id, None)?;
                    std::fs::read(&path).map_err(CasError::Io)
                }
            }
        }

        fn fetch_payload(&self, id: Hash256, staging: &mut StagingWriter) -> Result<(), CasError> {
            if id == self.pause_blob {
                let mut st = self.state.lock().unwrap();
                if !st.0 {
                    st.0 = true;
                    st.1 = true;
                    self.cv.notify_all();
                    while !st.2 {
                        st = self.cv.wait(st).unwrap();
                    }
                }
            }
            let fd = self.backing.ensure_blob(id)?;
            let mut f = fd.try_clone_file()?;
            let mut buf = [0u8; 64 * 1024];
            loop {
                let n = f.read(&mut buf)?;
                if n == 0 {
                    break;
                }
                staging.write_all(&buf[..n])?;
            }
            Ok(())
        }
    }

    let tmp = temp_dir("aborted-snap-pin");
    let backing_cas =
        CasStore::open(CasConfig::new(tmp.join("backing_cas")), Arc::new(NoopFetcher)).unwrap();

    let cs = DEFAULT_CHUNK_SIZE as usize;
    let c0 = backing_cas.put_blob_bytes_local(&vec![0xAAu8; cs]).unwrap();
    let c1 = backing_cas.put_blob_bytes_local(&vec![0xBBu8; cs]).unwrap();
    let init_size = (cs as u64) * 2;
    let (ext_id, ext_bytes) =
        ExtentShardBuilder::encode(init_size, DEFAULT_CHUNK_SIZE, &[c0, c1]).unwrap();
    backing_cas.put_extent_shard_local(ext_bytes).unwrap();
    let root = build_prolly_dir(
        &[DirEntryInput::file_chunked(
            b"big.bin".to_vec(),
            0o644,
            init_size,
            1,
            ext_id,
        )],
        backing_cas.as_ref(),
    )
    .unwrap();

    let fetcher = Arc::new(PauseOnceBlobFetcher {
        backing: Arc::clone(&backing_cas),
        pause_blob: c0,
        state: Mutex::new((false, false, false)),
        cv: Condvar::new(),
    });
    let cas = CasStore::open(
        CasConfig::new(tmp.join("cas")),
        Arc::clone(&fetcher) as Arc<dyn ObjectFetcher>,
    )
    .unwrap();

    let mnt = MountInstance::new(
        MountConfig {
            mount_id: "pin-race".into(),
            root_shard_id: root,
            scratch_root: tmp.join("scratch"),
            read_only: false,
        },
        Arc::clone(&cas),
    )
    .unwrap();

    // Shrink `big.bin` mid-chunk without reading `c0` locally; snapshot #1 must fetch `c0`
    // during `materialize_snapshot`, pausing deterministically inside `PauseOnceBlobFetcher`.
    let (big_ino, _) = mnt.lookup(ROOT_INO, b"big.bin").unwrap();
    mnt.setattr(big_ino, None, Some(1024), None).unwrap();

    let m1 = Arc::clone(&mnt);
    let t1 = thread::spawn(move || m1.snapshot(Some("release")));

    // Wait until snapshot #1 is paused inside Phase 2 (`frozen_gen == 1`).
    {
        let mut st = fetcher.state.lock().unwrap();
        while !st.1 {
            st = fetcher.cv.wait(st).unwrap();
        }
    }

    // Abort snapshot #1, unlink `big.bin`, write `winner.txt`, and complete snapshot #2 with pin "release".
    assert!(mnt.abort_snapshot(1));
    mnt.unlink(ROOT_INO, b"big.bin").unwrap();
    let (win_ino, _) = mnt.create(ROOT_INO, b"winner.txt", 0o644).unwrap();
    mnt.write(win_ino, 0, b"SNAPSHOT_2_WINS").unwrap();
    let snap2 = mnt.snapshot(Some("release")).unwrap();

    // Release snapshot #1 so it finishes `materialize_snapshot` and reaches the commit phase.
    {
        let mut st = fetcher.state.lock().unwrap();
        st.2 = true;
        fetcher.cv.notify_all();
    }

    let res1 = t1.join().unwrap();
    assert!(
        matches!(res1, Err(FsError::Busy(_))),
        "aborted snapshot #1 must fail with Busy, got {res1:?}"
    );

    // Durable pin `roots/release.root` MUST still point to snapshot #2 (NEVER overwritten by #1!).
    let pin_hex = fs::read_to_string(tmp.join("cas/roots/release.root"))
        .unwrap()
        .trim()
        .to_string();
    assert_eq!(
        pin_hex,
        snap2.new_root_shard_id.to_hex(),
        "aborted snapshot #1 overwrote snapshot #2's named pin!"
    );

    let _ = fs::remove_dir_all(&tmp);
}

#[test]
fn create_mkdir_symlink_revalidate_against_concurrent_advance_base() {
    use merklefs_cas::{CasError, MetaKind, ObjectFetcher, StagingWriter};
    use merklefs_delta::RebasePlan;
    use std::sync::{Condvar, Mutex};

    struct PauseShardFetcher {
        backing: Arc<CasStore>,
        pause_shard: Hash256,
        state: Mutex<(bool, bool, bool)>, // (armed, entered, released)
        cv: Condvar,
    }

    impl ObjectFetcher for PauseShardFetcher {
        fn fetch_metadata(&self, kind: MetaKind, id: Hash256) -> Result<Vec<u8>, CasError> {
            if kind == MetaKind::DirShard && id == self.pause_shard {
                let mut st = self.state.lock().unwrap();
                if st.0 {
                    st.0 = false;
                    st.1 = true;
                    self.cv.notify_all();
                    while !st.2 {
                        st = self.cv.wait(st).unwrap();
                    }
                }
            }
            match kind {
                MetaKind::DirShard => Ok(self.backing.ensure_dir_shard(id)?.as_bytes().to_vec()),
                MetaKind::ExtentShard => {
                    let path = self.backing.object_path(merklefs_cas::ObjectKind::ExtentShard, id);
                    self.backing.ensure_extent_shard(id, None)?;
                    std::fs::read(&path).map_err(CasError::Io)
                }
            }
        }

        fn fetch_payload(&self, id: Hash256, _staging: &mut StagingWriter) -> Result<(), CasError> {
            Err(CasError::NotFound(id))
        }
    }

    #[derive(Clone, Copy)]
    enum Op {
        Create,
        Mkdir,
        Symlink,
    }

    for (op_name, op) in [
        ("create", Op::Create),
        ("mkdir", Op::Mkdir),
        ("symlink", Op::Symlink),
    ] {
        let tmp = temp_dir(&format!("create-rebase-race-{op_name}"));
        let backing_cas =
            CasStore::open(CasConfig::new(tmp.join("backing_cas")), Arc::new(NoopFetcher)).unwrap();

        // Subdir `d` initially contains only `seed.txt` (shard `d_v1` lives only in backing_cas).
        let d_v1 = build_prolly_dir(
            &[DirEntryInput::file_inline(
                b"seed.txt".to_vec(),
                0o644,
                1,
                b"seed".to_vec(),
            )],
            backing_cas.as_ref(),
        )
        .unwrap();
        let root_v1 = build_prolly_dir(
            &[DirEntryInput::dir(b"d".to_vec(), 0o755, 1, d_v1)],
            backing_cas.as_ref(),
        )
        .unwrap();

        let fetcher = Arc::new(PauseShardFetcher {
            backing: Arc::clone(&backing_cas),
            pause_shard: d_v1,
            state: Mutex::new((true, false, false)),
            cv: Condvar::new(),
        });
        let cas = CasStore::open(
            CasConfig::new(tmp.join("cas")),
            Arc::clone(&fetcher) as Arc<dyn ObjectFetcher>,
        )
        .unwrap();

        // Build `d_v2` (and `root_v2`) in local CAS where `race_name` is already committed in base!
        let sub_inner = build_prolly_dir(
            &[DirEntryInput::file_inline(
                b"keep.txt".to_vec(),
                0o644,
                2,
                b"DO_NOT_HIDE".to_vec(),
            )],
            cas.as_ref(),
        )
        .unwrap();
        let committed_entry = match op {
            Op::Create => DirEntryInput::file_inline(
                b"race_name".to_vec(),
                0o644,
                2,
                b"COMMITTED_FILE".to_vec(),
            ),
            Op::Mkdir => DirEntryInput::dir(b"race_name".to_vec(), 0o755, 2, sub_inner),
            Op::Symlink => DirEntryInput::symlink(b"race_name".to_vec(), 2, b"real/target".to_vec()),
        };
        let d_v2 = build_prolly_dir(
            &[
                committed_entry,
                DirEntryInput::file_inline(b"seed.txt".to_vec(), 0o644, 1, b"seed".to_vec()),
            ],
            cas.as_ref(),
        )
        .unwrap();
        let root_v2 = build_prolly_dir(
            &[DirEntryInput::dir(b"d".to_vec(), 0o755, 2, d_v2)],
            cas.as_ref(),
        )
        .unwrap();

        let mnt = MountInstance::new(
            MountConfig {
                mount_id: format!("cr-{op_name}"),
                root_shard_id: root_v1,
                scratch_root: tmp.join("scratch"),
                read_only: false,
            },
            Arc::clone(&cas),
        )
        .unwrap();

        // Look up `d` (fetches `root_v1` only; `d_v1` stays cold!).
        let (d_ino, _) = mnt.lookup(ROOT_INO, b"d").unwrap();

        // Seal a snapshot so we can deterministically `advance_base` `d_ino` from `d_v1` -> `d_v2`
        // right while Thread 1 is paused inside `lookup_for_mutation` on `d_v1`.
        let frozen = mnt.seal_snapshot().unwrap();
        let mut dir_rebases = std::collections::HashMap::new();
        dir_rebases.insert(ROOT_INO, root_v2);
        dir_rebases.insert(d_ino, d_v2);
        let plan = RebasePlan {
            base_epoch: frozen.base_epoch,
            frozen_gen: frozen.frozen_gen,
            new_base_root: root_v2,
            dir_rebases,
            file_rebases: std::collections::HashMap::new(),
            removed_bindings: Vec::new(),
            retained_bindings: Vec::new(),
            changed_files: 1,
        };

        let m1 = Arc::clone(&mnt);
        let t1 = thread::spawn(move || match op {
            Op::Create => m1.create(d_ino, b"race_name", 0o644),
            Op::Mkdir => m1.mkdir(d_ino, b"race_name", 0o755),
            Op::Symlink => m1.symlink(d_ino, b"race_name", b"evil/target"),
        });

        // Wait until Thread 1 is paused fetching `d_v1`.
        {
            let mut st = fetcher.state.lock().unwrap();
            while !st.1 {
                st = fetcher.cv.wait(st).unwrap();
            }
        }

        // Advance base to `d_v2` (folding `race_name` into base with an empty overlay!).
        assert!(mnt.advance_base(plan).unwrap());
        drop(frozen);

        // Resume Thread 1: `d_v1` says `race_name` is absent, but `d_ino` now has `d_v2`!
        {
            let mut st = fetcher.state.lock().unwrap();
            st.2 = true;
            fetcher.cv.notify_all();
        }

        let res = t1.join().unwrap();
        assert!(
            matches!(res, Err(FsError::AlreadyExists)),
            "{op_name} must detect concurrent advance_base and return AlreadyExists, got {res:?}"
        );

        // Confirm committed entry in `d_v2` was NOT overwritten or hidden!
        let (live_ino, _) = mnt.lookup(d_ino, b"race_name").unwrap();
        match op {
            Op::Create => assert_eq!(mnt.read(live_ino, 0, 64).unwrap(), b"COMMITTED_FILE"),
            Op::Mkdir => {
                let (k_ino, _) = mnt.lookup(live_ino, b"keep.txt").unwrap();
                assert_eq!(mnt.read(k_ino, 0, 64).unwrap(), b"DO_NOT_HIDE");
            }
            Op::Symlink => assert_eq!(mnt.readlink(live_ino).unwrap(), b"real/target"),
        }

        let _ = fs::remove_dir_all(&tmp);
    }
}

#[test]
fn stale_opendir_scan_after_rename_and_snapshot_does_not_reinsert_alias() {
    use merklefs_cas::{CasError, MetaKind, ObjectFetcher, StagingWriter};
    use std::sync::{Condvar, Mutex};

    struct PauseLeafFetcher {
        backing: Arc<CasStore>,
        pause_shard: Hash256,
        state: Mutex<(bool, bool, bool)>,
        cv: Condvar,
    }

    impl ObjectFetcher for PauseLeafFetcher {
        fn fetch_metadata(&self, kind: MetaKind, id: Hash256) -> Result<Vec<u8>, CasError> {
            if kind == MetaKind::DirShard && id == self.pause_shard {
                let mut st = self.state.lock().unwrap();
                if st.0 {
                    st.0 = false;
                    st.1 = true;
                    self.cv.notify_all();
                    while !st.2 {
                        st = self.cv.wait(st).unwrap();
                    }
                }
            }
            match kind {
                MetaKind::DirShard => Ok(self.backing.ensure_dir_shard(id)?.as_bytes().to_vec()),
                MetaKind::ExtentShard => {
                    let path = self.backing.object_path(merklefs_cas::ObjectKind::ExtentShard, id);
                    self.backing.ensure_extent_shard(id, None)?;
                    std::fs::read(&path).map_err(CasError::Io)
                }
            }
        }

        fn fetch_payload(&self, id: Hash256, _staging: &mut StagingWriter) -> Result<(), CasError> {
            Err(CasError::NotFound(id))
        }
    }

    let tmp = temp_dir("stale-opendir-alias");
    let backing_cas =
        CasStore::open(CasConfig::new(tmp.join("backing_cas")), Arc::new(NoopFetcher)).unwrap();

    // Build a 2-leaf Prolly directory (> MAX_LEAF_ENTRIES = 1024) so `first_leaf_id` stays
    // cold while `z_target.txt` lives in the last leaf!
    let mut entries: Vec<DirEntryInput> = (0..1200u32)
        .map(|i| {
            DirEntryInput::file_inline(
                format!("f_{i:04}.txt").into_bytes(),
                0o644,
                1,
                b"x".to_vec(),
            )
        })
        .collect();
    entries.push(DirEntryInput::file_inline(
        b"z_target.txt".to_vec(),
        0o644,
        1,
        b"LIVE_Y_DATA".to_vec(),
    ));
    let root = build_prolly_dir(&entries, backing_cas.as_ref()).unwrap();
    let root_shard = backing_cas.ensure_dir_shard(root).unwrap();
    assert!(root_shard.is_radix_internal());
    let first_leaf_id = root_shard.entry(0).target_id;

    let fetcher = Arc::new(PauseLeafFetcher {
        backing: Arc::clone(&backing_cas),
        pause_shard: first_leaf_id,
        state: Mutex::new((true, false, false)),
        cv: Condvar::new(),
    });
    let cas = CasStore::open(
        CasConfig::new(tmp.join("cas")),
        Arc::clone(&fetcher) as Arc<dyn ObjectFetcher>,
    )
    .unwrap();

    // Pre-build `root_v2` in local CAS where `z_target.txt` has been renamed to `z_moved.txt`.
    let root_v2 = build_prolly_dir(
        &[DirEntryInput::file_inline(
            b"z_moved.txt".to_vec(),
            0o644,
            2,
            b"LIVE_Y_DATA".to_vec(),
        )],
        cas.as_ref(),
    )
    .unwrap();

    let mnt = MountInstance::new(
        MountConfig {
            mount_id: "stale-opendir".into(),
            root_shard_id: root,
            scratch_root: tmp.join("scratch"),
            read_only: false,
        },
        Arc::clone(&cas),
    )
    .unwrap();

    // Instantiate `z_target.txt` (touches only root + last leaf; `first_leaf_id` stays cold!).
    let (z_ino, _) = mnt.lookup(ROOT_INO, b"z_target.txt").unwrap();

    // Start `opendir(ROOT_INO)` on Thread 1: it captures old `base_shard = root` and pauses on `first_leaf_id`.
    let m1 = Arc::clone(&mnt);
    let t_opendir = thread::spawn(move || m1.opendir(ROOT_INO));

    {
        let mut st = fetcher.state.lock().unwrap();
        while !st.1 {
            st = fetcher.cv.wait(st).unwrap();
        }
    }

    // Rename `z_target.txt` -> `z_moved.txt` and advance base to `root_v2` without touching `first_leaf_id`.
    mnt.rename(ROOT_INO, b"z_target.txt", ROOT_INO, b"z_moved.txt")
        .unwrap();
    let frozen = mnt.seal_snapshot().unwrap();
    let mut dir_rebases = std::collections::HashMap::new();
    dir_rebases.insert(ROOT_INO, root_v2);
    let plan = merklefs_delta::RebasePlan {
        base_epoch: frozen.base_epoch,
        frozen_gen: frozen.frozen_gen,
        new_base_root: root_v2,
        dir_rebases,
        file_rebases: std::collections::HashMap::new(),
        removed_bindings: Vec::new(),
        retained_bindings: Vec::new(),
        changed_files: 0,
    };
    assert!(mnt.advance_base(plan).unwrap());
    drop(frozen);

    // Resume stale `opendir`: it now scans the old last leaf containing `z_target.txt`.
    {
        let mut st = fetcher.state.lock().unwrap();
        st.2 = true;
        fetcher.cv.notify_all();
    }
    let _dh = t_opendir.join().unwrap().unwrap();

    // Stale `opendir` MUST NOT have re-inserted `(ROOT_INO, "z_target.txt") -> z_ino` into `dentries`!
    assert!(matches!(
        mnt.lookup(ROOT_INO, b"z_target.txt"),
        Err(FsError::NotFound)
    ));
    assert!(matches!(
        mnt.unlink(ROOT_INO, b"z_target.txt"),
        Err(FsError::NotFound)
    ));
    let (live_y, _) = mnt.lookup(ROOT_INO, b"z_moved.txt").unwrap();
    assert_eq!(live_y, z_ino);
    assert_eq!(mnt.read(live_y, 0, 64).unwrap(), b"LIVE_Y_DATA");

    let _ = fs::remove_dir_all(&tmp);
}

#[test]
fn rename_out_of_detached_swap_subtree_is_rejected() {
    let tmp = temp_dir("rename-detached-swap");
    let cas = setup_cas(&tmp);

    let sub_shard = build_prolly_dir(
        &[DirEntryInput::file_inline(
            b"secret.txt".to_vec(),
            0o644,
            1,
            b"DETACHED_DATA".to_vec(),
        )],
        cas.as_ref(),
    )
    .unwrap();
    let old_tree_shard = build_prolly_dir(
        &[DirEntryInput::dir(b"sub".to_vec(), 0o755, 1, sub_shard)],
        cas.as_ref(),
    )
    .unwrap();
    let new_tree_shard = build_prolly_dir(
        &[DirEntryInput::file_inline(
            b"fresh.txt".to_vec(),
            0o644,
            2,
            b"NEW_TREE".to_vec(),
        )],
        cas.as_ref(),
    )
    .unwrap();
    let root = build_prolly_dir(
        &[DirEntryInput::dir(
            b"tree".to_vec(),
            0o755,
            1,
            old_tree_shard,
        )],
        cas.as_ref(),
    )
    .unwrap();

    let mnt = MountInstance::new(
        MountConfig {
            mount_id: "detach-rename".into(),
            root_shard_id: root,
            scratch_root: tmp.join("scratch"),
            read_only: false,
        },
        Arc::clone(&cas),
    )
    .unwrap();

    // Retain `sub_ino` and instantiate `secret.txt` BEFORE swapping `/tree`.
    let (tree_ino, _) = mnt.lookup(ROOT_INO, b"tree").unwrap();
    let (sub_ino, _) = mnt.lookup(tree_ino, b"sub").unwrap();
    let _ = mnt.lookup(sub_ino, b"secret.txt").unwrap();

    mnt.swap_subtree(&[b"tree"], new_tree_shard).unwrap();

    // Attempting to rename `secret.txt` out of detached `sub_ino` into `ROOT_INO` MUST fail!
    assert!(matches!(
        mnt.rename(sub_ino, b"secret.txt", ROOT_INO, b"escaped.txt"),
        Err(FsError::NotFound)
    ));
    assert!(matches!(
        mnt.lookup(ROOT_INO, b"escaped.txt"),
        Err(FsError::NotFound)
    ));

    let snap = mnt.snapshot(None).unwrap();
    let verify = MountInstance::new(
        MountConfig {
            mount_id: "detach-rename-verify".into(),
            root_shard_id: snap.new_root_shard_id,
            scratch_root: tmp.join("scratch"),
            read_only: true,
        },
        Arc::clone(&cas),
    )
    .unwrap();
    assert!(matches!(
        verify.lookup(ROOT_INO, b"escaped.txt"),
        Err(FsError::NotFound)
    ));
    let (vt, _) = verify.lookup(ROOT_INO, b"tree").unwrap();
    let (vf, _) = verify.lookup(vt, b"fresh.txt").unwrap();
    assert_eq!(verify.read(vf, 0, 64).unwrap(), b"NEW_TREE");

    let _ = fs::remove_dir_all(&tmp);
}



