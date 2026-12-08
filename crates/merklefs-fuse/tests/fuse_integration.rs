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
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use merklefs_cas::{CasConfig, CasStore, NoopFetcher};
use merklefs_delta::ROOT_INO;
use merklefs_format::{build_prolly_dir, DirEntryInput, ExtentShardBuilder, DEFAULT_CHUNK_SIZE};
use merklefs_fs::{ingest_dir, MountConfig, MountInstance};
use merklefs_fuse::{mount_merklefs, FuseMountOptions, FuseTransportMode};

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

#[test]
fn live_fuse_stale_passthrough_after_truncate_snapshot_and_pre1970_mtime() {
    let _ = fs::write("/sys/module/fuse/parameters/enable_uring", "1");

    let tmp = temp_dir("stale-pt");
    let src = tmp.join("src");
    let mnt_dir = tmp.join("mnt");
    fs::create_dir_all(&src).unwrap();
    fs::create_dir_all(&mnt_dir).unwrap();

    // Three >16 KiB files so all three open with FUSE_PASSTHROUGH.
    let big_a: Vec<u8> = (0..64 * 1024).map(|i| (i % 251) as u8).collect();
    let big_b: Vec<u8> = (0..64 * 1024).map(|i| ((i * 7) % 251) as u8).collect();
    let big_c: Vec<u8> = (0..64 * 1024).map(|i| ((i * 13) % 251) as u8).collect();
    fs::write(src.join("trunc_pt.bin"), &big_a).unwrap();
    fs::write(src.join("trunc_small.bin"), &big_b).unwrap();
    fs::write(src.join("direct_trunc.bin"), &big_c).unwrap();

    let cas = CasStore::open(CasConfig::new(tmp.join("cas")), Arc::new(NoopFetcher)).unwrap();
    let ingested = ingest_dir(&cas, &src).unwrap();
    let m = MountInstance::new(
        MountConfig {
            mount_id: "fuse-stale-pt".into(),
            root_shard_id: ingested.root_shard_id,
            scratch_root: tmp.join("scratch"),
            read_only: false,
        },
        Arc::clone(&cas),
    )
    .unwrap();
    let handle = mount_merklefs(Arc::clone(&m), &mnt_dir, FuseMountOptions::default()).unwrap();
    thread::sleep(Duration::from_millis(50));

    let p_a = mnt_dir.join("trunc_pt.bin");
    let p_b = mnt_dir.join("trunc_small.bin");
    let p_c = mnt_dir.join("direct_trunc.bin");

    // 1. Warm cached FUSE_PASSTHROUGH backing_ids for all three files and close them.
    assert_eq!(fs::read(&p_a).unwrap(), big_a);
    assert_eq!(fs::read(&p_b).unwrap(), big_b);
    assert_eq!(fs::read(&p_c).unwrap(), big_c);
    if handle.passthrough_active() {
        let (pt_opens, _, _) = handle.open_stats();
        assert!(pt_opens >= 3, "expected >=3 passthrough opens, got {pt_opens}");
    }

    // 2. Truncate `trunc_pt.bin` via FUSE to 20 KiB (still >16 KiB passthrough threshold after SNAPSHOT)
    //    and `trunc_small.bin` via FUSE to 100 bytes.
    OpenOptions::new()
        .write(true)
        .open(&p_a)
        .unwrap()
        .set_len(20 * 1024)
        .unwrap();
    OpenOptions::new()
        .write(true)
        .open(&p_b)
        .unwrap()
        .set_len(100)
        .unwrap();

    // 3. Also truncate `direct_trunc.bin` directly via MountInstance::setattr (bypassing cb_setattr)
    //    to exercise BackingIdTable content_id mismatch eviction + advance_base invalidation hook.
    let (ino_c, _) = m.lookup(ROOT_INO, b"direct_trunc.bin").unwrap();
    m.setattr(ino_c, None, Some(24 * 1024), None).unwrap();

    // 4. SNAPSHOT promotes all three truncated DirtyScratch files to fresh BaseBlob/BaseInline.
    let _snap = m.snapshot(Some("after-trunc")).unwrap();
    thread::sleep(Duration::from_millis(30));

    // 5. Re-open and read through FUSE: MUST observe exact truncated bytes, never stale pre-truncate blobs!
    let got_a = fs::read(&p_a).unwrap();
    assert_eq!(got_a.len(), 20 * 1024);
    assert_eq!(got_a, &big_a[..20 * 1024]);

    let got_b = fs::read(&p_b).unwrap();
    assert_eq!(got_b.len(), 100);
    assert_eq!(got_b, &big_b[..100]);

    let got_c = fs::read(&p_c).unwrap();
    assert_eq!(got_c.len(), 24 * 1024);
    assert_eq!(got_c, &big_c[..24 * 1024]);

    // 6. Pre-1970 mtime regression: -1.5s before Unix epoch => tv_sec = -2, tv_nsec = 500_000_000.
    let (ino_b, _) = m.lookup(ROOT_INO, b"trunc_small.bin").unwrap();
    m.setattr(ino_b, None, None, Some(-1_500_000_000)).unwrap();
    handle.notify_inval_inode(ino_b);
    thread::sleep(Duration::from_millis(30));
    let meta_b = fs::metadata(&p_b).unwrap();
    assert_eq!(meta_b.mtime(), -2);
    assert_eq!(meta_b.mtime_nsec(), 500_000_000);

    drop(handle);
    let _ = fs::remove_dir_all(&tmp);
}

#[test]
fn live_fuse_fsync_regular_and_chunked() {
    let _ = fs::write("/sys/module/fuse/parameters/enable_uring", "1");

    let tmp = temp_dir("fsync");
    let mnt_dir = tmp.join("mnt");
    fs::create_dir_all(&mnt_dir).unwrap();

    let cas = CasStore::open(CasConfig::new(tmp.join("cas")), Arc::new(NoopFetcher)).unwrap();
    let reg_data = vec![0x33u8; 8 * 1024];
    let reg_id = cas.put_blob_bytes_local(&reg_data).unwrap();

    let cs = DEFAULT_CHUNK_SIZE as usize;
    let c0 = cas.put_blob_bytes_local(&vec![0x11u8; cs]).unwrap();
    let c1 = cas.put_blob_bytes_local(&vec![0x22u8; cs]).unwrap();
    let chunked_size = (cs as u64) * 2;
    let (ext_id, ext_bytes) =
        ExtentShardBuilder::encode(chunked_size, DEFAULT_CHUNK_SIZE, &[c0, c1]).unwrap();
    cas.put_extent_shard_local(ext_bytes).unwrap();

    let root = build_prolly_dir(
        &[
            DirEntryInput::file_blob(
                b"regular.bin".to_vec(),
                0o644,
                reg_data.len() as u64,
                1,
                reg_id,
            ),
            DirEntryInput::file_chunked(b"chunked.bin".to_vec(), 0o644, chunked_size, 1, ext_id),
            DirEntryInput::file_inline(b"base_ro.txt".to_vec(), 0o644, 1, b"immutable".to_vec()),
        ],
        cas.as_ref(),
    )
    .unwrap();

    let m = MountInstance::new(
        MountConfig {
            mount_id: "fuse-fsync".into(),
            root_shard_id: root,
            scratch_root: tmp.join("scratch"),
            read_only: false,
        },
        Arc::clone(&cas),
    )
    .unwrap();
    let handle = mount_merklefs(Arc::clone(&m), &mnt_dir, FuseMountOptions::default()).unwrap();
    thread::sleep(Duration::from_millis(50));

    // Regular CoW scratch file fsync + fdatasync.
    {
        let mut f = OpenOptions::new()
            .read(true)
            .write(true)
            .open(mnt_dir.join("regular.bin"))
            .unwrap();
        f.write_all(b"FSYNC_REGULAR_OK").unwrap();
        f.sync_data().unwrap();
        f.sync_all().unwrap();
    }
    assert_eq!(
        &fs::read(mnt_dir.join("regular.bin")).unwrap()[..16],
        b"FSYNC_REGULAR_OK"
    );

    // Chunked file dirty_chunks fsync + fdatasync.
    {
        let mut f = OpenOptions::new()
            .read(true)
            .write(true)
            .open(mnt_dir.join("chunked.bin"))
            .unwrap();
        f.write_all(b"CHUNK0_SYNC").unwrap();
        f.seek(SeekFrom::Start(cs as u64)).unwrap();
        f.write_all(b"CHUNK1_SYNC").unwrap();
        f.sync_data().unwrap();
        f.sync_all().unwrap();
    }
    {
        let mut f = File::open(mnt_dir.join("chunked.bin")).unwrap();
        let mut b0 = [0u8; 11];
        f.read_exact(&mut b0).unwrap();
        assert_eq!(&b0, b"CHUNK0_SYNC");
        f.seek(SeekFrom::Start(cs as u64)).unwrap();
        let mut b1 = [0u8; 11];
        f.read_exact(&mut b1).unwrap();
        assert_eq!(&b1, b"CHUNK1_SYNC");
    }

    // Read-only base file fsync succeeds.
    {
        let f = File::open(mnt_dir.join("base_ro.txt")).unwrap();
        f.sync_data().unwrap();
        f.sync_all().unwrap();
    }

    drop(handle);
    let _ = fs::remove_dir_all(&tmp);
}

#[test]
fn live_fuse_busy_unmount_completes_promptly() {
    let _ = fs::write("/sys/module/fuse/parameters/enable_uring", "1");

    for (tag, transport) in [
        ("uring", FuseTransportMode::IoUring),
        ("classic", FuseTransportMode::ClassicAsync),
    ] {
        let tmp = temp_dir(&format!("busy-umount-{tag}"));
        let src = tmp.join("src");
        let mnt_dir = tmp.join("mnt");
        fs::create_dir_all(&src).unwrap();
        fs::create_dir_all(&mnt_dir).unwrap();
        fs::write(src.join("held.txt"), b"keep-mount-busy").unwrap();

        let cas = CasStore::open(CasConfig::new(tmp.join("cas")), Arc::new(NoopFetcher)).unwrap();
        let ingested = ingest_dir(&cas, &src).unwrap();
        let m = MountInstance::new(
            MountConfig {
                mount_id: format!("fuse-busy-{tag}"),
                root_shard_id: ingested.root_shard_id,
                scratch_root: tmp.join("scratch"),
                read_only: false,
            },
            Arc::clone(&cas),
        )
        .unwrap();
        let mut opts = FuseMountOptions::default();
        opts.transport = transport;
        let handle = mount_merklefs(Arc::clone(&m), &mnt_dir, opts).unwrap();
        thread::sleep(Duration::from_millis(50));

        // Hold an open file descriptor inside the mount so `umount` fails EBUSY and falls back
        // to lazy unmount + sysfs FUSE connection abort.
        let mut held_fd = File::open(mnt_dir.join("held.txt")).unwrap();
        let mut buf = [0u8; 15];
        held_fd.read_exact(&mut buf).unwrap();
        assert_eq!(&buf, b"keep-mount-busy");

        let t0 = Instant::now();
        drop(handle);
        let elapsed = t0.elapsed();
        assert!(
            elapsed < Duration::from_secs(3),
            "{tag}: busy unmount hung or took too long: {elapsed:?}"
        );

        drop(held_fd);
        let _ = fs::remove_dir_all(&tmp);
    }
}

#[test]
fn live_fuse_setattr_rejects_chown_eperm_and_preserves_chmod_utimens_truncate() {
    use std::ffi::CString;
    use std::os::unix::ffi::OsStrExt;
    use std::os::unix::fs::PermissionsExt;

    let _ = fs::write("/sys/module/fuse/parameters/enable_uring", "1");

    let tmp = temp_dir("setattr-chown");
    let src = tmp.join("src");
    let mnt_dir = tmp.join("mnt");
    fs::create_dir_all(&src).unwrap();
    fs::create_dir_all(&mnt_dir).unwrap();
    fs::write(src.join("file.txt"), b"0123456789").unwrap();

    let cas = CasStore::open(CasConfig::new(tmp.join("cas")), Arc::new(NoopFetcher)).unwrap();
    let ingested = ingest_dir(&cas, &src).unwrap();
    let m = MountInstance::new(
        MountConfig {
            mount_id: "fuse-chown".into(),
            root_shard_id: ingested.root_shard_id,
            scratch_root: tmp.join("scratch"),
            read_only: false,
        },
        Arc::clone(&cas),
    )
    .unwrap();
    let handle = mount_merklefs(Arc::clone(&m), &mnt_dir, FuseMountOptions::default()).unwrap();
    thread::sleep(Duration::from_millis(50));

    let fpath = mnt_dir.join("file.txt");
    let cpath = CString::new(fpath.as_os_str().as_bytes()).unwrap();

    // 1. chown (UID, GID, and both) MUST fail with EPERM rather than silently succeeding.
    for (uid, gid) in [(1000u32, 1000u32), (1000u32, u32::MAX), (u32::MAX, 1000u32)] {
        let rc = unsafe { libc::chown(cpath.as_ptr(), uid, gid) };
        assert_eq!(rc, -1, "chown({uid}, {gid}) must fail");
        let err = std::io::Error::last_os_error();
        assert_eq!(
            err.raw_os_error(),
            Some(libc::EPERM),
            "expected EPERM from chown({uid}, {gid}), got {err:?}"
        );
    }

    // 2. chmod continues to work.
    fs::set_permissions(&fpath, fs::Permissions::from_mode(0o755)).unwrap();
    assert_eq!(fs::metadata(&fpath).unwrap().mode() & 0o7777, 0o755);

    // 3. utimensat (setting both ATIME and MTIME, as `touch` does) continues to work.
    let times = [
        libc::timespec {
            tv_sec: 1_700_000_000,
            tv_nsec: 0,
        },
        libc::timespec {
            tv_sec: 1_700_000_123,
            tv_nsec: 456_000_000,
        },
    ];
    let rc = unsafe { libc::utimensat(libc::AT_FDCWD, cpath.as_ptr(), times.as_ptr(), 0) };
    assert_eq!(
        rc,
        0,
        "utimensat failed: {:?}",
        std::io::Error::last_os_error()
    );
    let meta = fs::metadata(&fpath).unwrap();
    assert_eq!(meta.mtime(), 1_700_000_123);
    assert_eq!(meta.mtime_nsec(), 456_000_000);

    // 4. truncate continues to work.
    OpenOptions::new()
        .write(true)
        .open(&fpath)
        .unwrap()
        .set_len(4)
        .unwrap();
    assert_eq!(fs::read(&fpath).unwrap(), b"0123");

    drop(handle);
    let _ = fs::remove_dir_all(&tmp);
}
