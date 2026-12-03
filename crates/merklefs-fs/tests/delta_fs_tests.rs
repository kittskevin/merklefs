use std::collections::BTreeMap;
use std::fs;
use std::path::PathBuf;
use std::sync::Arc;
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
