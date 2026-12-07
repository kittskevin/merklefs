use std::collections::BTreeMap;
use std::fs;
use std::path::PathBuf;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::thread;
use std::time::{SystemTime, UNIX_EPOCH};

use merklefs_cas::{CasConfig, CasStore, NoopFetcher};
use merklefs_delta::ROOT_INO;
use merklefs_format::{
    build_prolly_dir, DirEntryInput, ExtentShardBuilder, Hash256, DEFAULT_CHUNK_SIZE,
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
