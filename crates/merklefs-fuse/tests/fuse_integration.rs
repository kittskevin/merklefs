//! Live Linux 6.18 FUSE release-gate integration tests:
//! - FUSE-over-io_uring + selective FUSE_PASSTHROUGH
//! - Held RO passthrough fd + concurrent O_RDWR open & write (zero EIO!)
//! - Open-unlinked orphan file + name recreation
//! - `remove_dir_all` (`rm -rf`) over paginated readdir
//! - Live `SNAPSHOT` + `ADVANCE_BASE` preserving `st_ino` + O(1) `CLONE`
//! - Live `SWAP_SUBTREE` with off-thread dcache invalidation

use std::fs::{self, File, OpenOptions};
use std::io::{Read, Seek, SeekFrom, Write};
use std::os::unix::fs::MetadataExt;
use std::path::PathBuf;
use std::sync::Arc;
use std::thread;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use merklefs_cas::{CasConfig, CasStore, NoopFetcher};
use merklefs_format::{build_prolly_dir, DirEntryInput};
use merklefs_fs::{ingest_dir, MountConfig, MountInstance};
use merklefs_fuse::{mount_merklefs, FuseMountOptions};

fn temp_dir(tag: &str) -> PathBuf {
    let ns = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap()
        .as_nanos();
    let p = std::env::temp_dir().join(format!(
        "merklefs-fuse-test-{tag}-{}-{ns}",
        std::process::id()
    ));
    fs::create_dir_all(&p).unwrap();
    p
}

#[test]
fn live_fuse_passthrough_cow_orphan_rmrf_snapshot_clone_and_swap() {
    // Enable FUSE-over-io_uring in kernel if writable (running as root in WSL2).
    let _ = fs::write("/sys/module/fuse/parameters/enable_uring", "1");

    let tmp = temp_dir("e2e");
    let src = tmp.join("src");
    let mnt1_dir = tmp.join("mnt1");
    let mnt2_dir = tmp.join("mnt2");
    fs::create_dir_all(src.join("rm_target/nested")).unwrap();
    fs::create_dir_all(src.join("sub")).unwrap();
    fs::create_dir_all(&mnt1_dir).unwrap();
    fs::create_dir_all(&mnt2_dir).unwrap();

    // Populate inline (<=4K), small CAS (8K), and passthrough CAS (64K) files + 60 files for rm -rf.
    fs::write(src.join("inline.txt"), b"hello-inline").unwrap();
    let small8k = vec![0x22u8; 8 * 1024];
    fs::write(src.join("small8k.bin"), &small8k).unwrap();
    let big64k = vec![0x5Au8; 64 * 1024];
    fs::write(src.join("big64k.bin"), &big64k).unwrap();
    fs::write(src.join("orphan.txt"), b"orig-orphan").unwrap();
    fs::write(src.join("sub/v1.txt"), b"subtree-v1").unwrap();
    std::os::unix::fs::symlink("inline.txt", src.join("link.txt")).unwrap();
    for i in 0..60 {
        fs::write(src.join(format!("rm_target/f_{i:02}.txt")), b"bye").unwrap();
    }
    fs::write(src.join("rm_target/nested/deep.txt"), b"deep").unwrap();

    let cas = CasStore::open(CasConfig::new(tmp.join("cas")), Arc::new(NoopFetcher)).unwrap();
    let ingested = ingest_dir(&cas, &src).unwrap();

    let m1 = MountInstance::new(
        MountConfig {
            mount_id: "fuse-e2e-1".into(),
            root_shard_id: ingested.root_shard_id,
            scratch_root: tmp.join("scratch"),
            read_only: false,
        },
        Arc::clone(&cas),
    )
    .unwrap();

    let handle1 = mount_merklefs(Arc::clone(&m1), &mnt1_dir, FuseMountOptions::default()).unwrap();
    // Allow FUSE_INIT handshake to settle.
    thread::sleep(Duration::from_millis(50));

    // 1. Verify inline, 8K io_uring, 64K FUSE_PASSTHROUGH, and symlink reads through real POSIX VFS.
    assert_eq!(fs::read(mnt1_dir.join("inline.txt")).unwrap(), b"hello-inline");
    assert_eq!(fs::read(mnt1_dir.join("small8k.bin")).unwrap(), small8k);
    assert_eq!(fs::read(mnt1_dir.join("big64k.bin")).unwrap(), big64k);
    assert_eq!(
        fs::read_link(mnt1_dir.join("link.txt")).unwrap(),
        PathBuf::from("inline.txt")
    );
    if handle1.passthrough_active() {
        let (pt_opens, daemon_opens, _) = handle1.open_stats();
        assert!(pt_opens >= 1, "64K file should have used FUSE_PASSTHROUGH");
        assert!(daemon_opens >= 2, "inline + 8K files should use daemon io_uring path");
    }

    // 2. RELEASE GATE 1: Held RO passthrough fd + concurrent O_RDWR open & write (MUST NOT EIO!).
    let big_path = mnt1_dir.join("big64k.bin");
    let orig_ino = fs::metadata(&big_path).unwrap().ino();
    {
        let mut ro_fd = File::open(&big_path).unwrap();
        let mut head = [0u8; 4];
        ro_fd.read_exact(&mut head).unwrap();
        assert_eq!(&head, &[0x5A; 4]);

        // Open O_RDWR while ro_fd is STILL open (kernel inode is in passthrough mode!).
        let mut rw_fd = OpenOptions::new()
            .read(true)
            .write(true)
            .open(&big_path)
            .expect("concurrent O_RDWR while RO passthrough held must NOT fail with EIO");
        rw_fd.seek(SeekFrom::Start(0)).unwrap();
        rw_fd.write_all(b"LIVE_COW_OK!").unwrap();
        rw_fd.seek(SeekFrom::Start(0)).unwrap();
        let mut check = [0u8; 12];
        rw_fd.read_exact(&mut check).unwrap();
        assert_eq!(&check, b"LIVE_COW_OK!");
        // st_ino stays identical across CoW!
        assert_eq!(fs::metadata(&big_path).unwrap().ino(), orig_ino);
    }
    // After closing both handles, fresh read sees the CoW bytes.
    let updated = fs::read(&big_path).unwrap();
    assert_eq!(&updated[..12], b"LIVE_COW_OK!");

    // 3. RELEASE GATE 2: Open-unlinked file + name recreation + orphan write.
    let orph_path = mnt1_dir.join("orphan.txt");
    {
        let mut held = OpenOptions::new().read(true).write(true).open(&orph_path).unwrap();
        fs::remove_file(&orph_path).unwrap();
        fs::write(&orph_path, b"fresh-replacement").unwrap();
        held.seek(SeekFrom::Start(0)).unwrap();
        held.write_all(b"orphan-write").unwrap();
        assert_eq!(fs::read(&orph_path).unwrap(), b"fresh-replacement");
    }

    // 4. RELEASE GATE 3: `rm -rf` (`remove_dir_all`) over 60 files + nested subdir.
    fs::remove_dir_all(mnt1_dir.join("rm_target")).unwrap();
    assert!(!mnt1_dir.join("rm_target").exists());

    // 5. RELEASE GATE 4: Live SNAPSHOT + ADVANCE_BASE preserves st_ino + O(1) CLONE mount!
    let created_path = mnt1_dir.join("created_turn1.txt");
    fs::write(&created_path, b"persisted-turn1").unwrap();
    let created_ino = fs::metadata(&created_path).unwrap().ino();

    let snap = m1.snapshot(Some("fuse-turn1")).unwrap();
    assert_eq!(fs::metadata(&big_path).unwrap().ino(), orig_ino);
    assert_eq!(fs::metadata(&created_path).unwrap().ino(), created_ino);

    let m2 = MountInstance::new(
        MountConfig {
            mount_id: "fuse-e2e-clone".into(),
            root_shard_id: snap.new_root_shard_id,
            scratch_root: tmp.join("scratch"),
            read_only: true,
        },
        Arc::clone(&cas),
    )
    .unwrap();
    let handle2 = mount_merklefs(Arc::clone(&m2), &mnt2_dir, FuseMountOptions::default()).unwrap();
    thread::sleep(Duration::from_millis(50));
    assert_eq!(
        fs::read(mnt2_dir.join("created_turn1.txt")).unwrap(),
        b"persisted-turn1"
    );
    assert_eq!(&fs::read(mnt2_dir.join("big64k.bin")).unwrap()[..12], b"LIVE_COW_OK!");
    assert!(!mnt2_dir.join("rm_target").exists());

    // 6. RELEASE GATE 5: Live SWAP_SUBTREE with off-thread notify_inval_entry!
    assert_eq!(fs::read(mnt1_dir.join("sub/v1.txt")).unwrap(), b"subtree-v1");
    let new_sub = build_prolly_dir(
        &[DirEntryInput::file_inline(
            b"v2.txt".to_vec(),
            0o644,
            10,
            b"subtree-v2-swapped".to_vec(),
        )],
        cas.as_ref(),
    )
    .unwrap();
    let swap = m1.swap_subtree(&[b"sub"], new_sub).unwrap();
    handle1.notify_inval_entry(swap.parent_ino, swap.leaf_name);
    thread::sleep(Duration::from_millis(50));
    assert!(!mnt1_dir.join("sub/v1.txt").exists());
    assert_eq!(
        fs::read(mnt1_dir.join("sub/v2.txt")).unwrap(),
        b"subtree-v2-swapped"
    );

    drop(handle2);
    drop(handle1);
    let _ = fs::remove_dir_all(&tmp);
}
