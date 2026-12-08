use std::collections::HashMap;
use std::fs;
use std::io::Write;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Barrier};
use std::thread;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use merklefs_cas::*;
use merklefs_format::*;
use parking_lot::Mutex;

fn temp_cas_dir(tag: &str) -> std::path::PathBuf {
    let ns = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap()
        .as_nanos();
    let p = std::env::temp_dir().join(format!("merklefs-cas-test-{tag}-{}-{ns}", std::process::id()));
    fs::create_dir_all(&p).unwrap();
    p
}

struct MockRemote {
    shards: Mutex<HashMap<Hash256, Vec<u8>>>,
    blobs: Mutex<HashMap<Hash256, Vec<u8>>>,
    shard_fetches: AtomicUsize,
    blob_fetches: AtomicUsize,
    fail_once: AtomicBool,
    panic_once: AtomicBool,
    delay_ms: u64,
}

impl MockRemote {
    fn new(delay_ms: u64) -> Arc<Self> {
        Arc::new(Self {
            shards: Mutex::new(HashMap::new()),
            blobs: Mutex::new(HashMap::new()),
            shard_fetches: AtomicUsize::new(0),
            blob_fetches: AtomicUsize::new(0),
            fail_once: AtomicBool::new(false),
            panic_once: AtomicBool::new(false),
            delay_ms,
        })
    }
}

impl ObjectFetcher for MockRemote {
    fn fetch_metadata(&self, _kind: MetaKind, id: Hash256) -> Result<Vec<u8>, CasError> {
        self.shard_fetches.fetch_add(1, Ordering::SeqCst);
        if self.delay_ms > 0 {
            thread::sleep(Duration::from_millis(self.delay_ms));
        }
        if self.panic_once.swap(false, Ordering::SeqCst) {
            panic!("simulated remote fetcher panic");
        }
        if self.fail_once.swap(false, Ordering::SeqCst) {
            return Err(CasError::Remote("transient 503".into()));
        }
        self.shards
            .lock()
            .get(&id)
            .cloned()
            .ok_or(CasError::NotFound(id))
    }

    fn fetch_payload(&self, id: Hash256, staging: &mut StagingWriter) -> Result<(), CasError> {
        self.blob_fetches.fetch_add(1, Ordering::SeqCst);
        if self.delay_ms > 0 {
            thread::sleep(Duration::from_millis(self.delay_ms));
        }
        let data = self
            .blobs
            .lock()
            .get(&id)
            .cloned()
            .ok_or(CasError::NotFound(id))?;
        staging.write_all(&data)?;
        Ok(())
    }
}

#[test]
fn single_flight_64_threads_coalesce_to_exactly_one_fetch() {
    let dir = temp_cas_dir("sf64");
    let remote = MockRemote::new(25);

    let payload = vec![0x5Au8; 64 * 1024];
    let blob_id = hash_blob(&payload);
    remote.blobs.lock().insert(blob_id, payload.clone());

    let (shard_id, shard_bytes) = DirShardBuilder::encode(
        false,
        &[DirEntryInput::file_blob(
            b"big.bin".to_vec(),
            0o644,
            payload.len() as u64,
            1,
            blob_id,
        )],
    )
    .unwrap();
    remote.shards.lock().insert(shard_id, shard_bytes);

    let cas = CasStore::open(CasConfig::new(&dir), Arc::clone(&remote) as Arc<dyn ObjectFetcher>).unwrap();

    let nthreads = 64usize;
    let barrier = Arc::new(Barrier::new(nthreads));
    let mut handles = Vec::with_capacity(nthreads);
    for _ in 0..nthreads {
        let cas = Arc::clone(&cas);
        let b = Arc::clone(&barrier);
        handles.push(thread::spawn(move || {
            b.wait();
            let s = cas.ensure_dir_shard(shard_id).unwrap();
            assert_eq!(s.entry_count(), 1);
            let fd = cas.ensure_blob(blob_id).unwrap();
            assert_eq!(fd.size(), 64 * 1024);
        }));
    }
    for h in handles {
        h.join().unwrap();
    }

    assert_eq!(remote.shard_fetches.load(Ordering::SeqCst), 1);
    assert_eq!(remote.blob_fetches.load(Ordering::SeqCst), 1);
    let _ = fs::remove_dir_all(&dir);
}

#[test]
fn single_flight_errors_not_cached_and_leader_panic_wakes_waiters() {
    let dir = temp_cas_dir("sf-err");
    let remote = MockRemote::new(15);
    let (shard_id, shard_bytes) = DirShardBuilder::encode(false, &[]).unwrap();
    remote.shards.lock().insert(shard_id, shard_bytes);

    let cas = CasStore::open(CasConfig::new(&dir), Arc::clone(&remote) as Arc<dyn ObjectFetcher>).unwrap();

    // 1. Transient error must not be cached: immediate retry succeeds.
    remote.fail_once.store(true, Ordering::SeqCst);
    assert!(cas.ensure_dir_shard(shard_id).is_err());
    assert!(cas.ensure_dir_shard(shard_id).is_ok());
    assert_eq!(remote.shard_fetches.load(Ordering::SeqCst), 2);

    // 2. Leader panic on a second shard must wake waiting threads with Cancelled (no deadlock!).
    let (s2_id, s2_bytes) = DirShardBuilder::encode(
        false,
        &[DirEntryInput::file_inline(
            b"ok".to_vec(),
            0o644,
            1,
            b"hi".to_vec(),
        )],
    )
    .unwrap();
    remote.shards.lock().insert(s2_id, s2_bytes);
    remote.panic_once.store(true, Ordering::SeqCst);

    let cas1 = Arc::clone(&cas);
    let cas2 = Arc::clone(&cas);
    let t1 = thread::spawn(move || cas1.ensure_dir_shard(s2_id));
    thread::sleep(Duration::from_millis(5));
    let t2 = thread::spawn(move || cas2.ensure_dir_shard(s2_id));

    let r1 = t1.join();
    let r2 = t2.join().expect("waiter must not panic");
    // Exactly one panicked or got cancelled; neither hung, and a subsequent retry succeeds!
    assert!(r1.is_err() || r2.is_err());
    assert!(cas.ensure_dir_shard(s2_id).is_ok());

    let _ = fs::remove_dir_all(&dir);
}

#[test]
fn crash_recovery_corrupt_impostor_replacement_and_gc_pinning() {
    let dir = temp_cas_dir("gc-crash");
    let tmp_orphan = dir.join("tmp").join("stale-crash.tmp");
    fs::create_dir_all(tmp_orphan.parent().unwrap()).unwrap();
    fs::write(&tmp_orphan, b"partial-write").unwrap();

    let remote = MockRemote::new(0);
    let evictable_data = vec![0x33u8; 8192];
    let evictable_id = hash_blob(&evictable_data);
    remote.blobs.lock().insert(evictable_id, evictable_data.clone());

    let pinned_data = vec![0x44u8; 8192];
    let pinned_id = hash_blob(&pinned_data);
    remote.blobs.lock().insert(pinned_id, pinned_data.clone());

    let cas = CasStore::open(CasConfig::new(&dir), Arc::clone(&remote) as Arc<dyn ObjectFetcher>).unwrap();
    // Startup must sweep orphaned tmp files.
    assert!(!tmp_orphan.exists());

    // Plant a corrupt impostor at a local blob's destination path -> put must detect and replace!
    let good_data = b"authentic local blob";
    let good_id = hash_blob(good_data);
    let good_path = cas.object_path(ObjectKind::Blob, good_id);
    fs::create_dir_all(good_path.parent().unwrap()).unwrap();
    fs::write(&good_path, b"corrupt-zero-or-garbage").unwrap();
    assert_eq!(cas.put_blob_bytes_local(good_data).unwrap(), good_id);
    assert_eq!(fs::read(&good_path).unwrap(), good_data);

    // Fetch two remote blobs: keep one pinned via CasFd, leave the other unreferenced.
    let held_fd = cas.ensure_blob(pinned_id).unwrap();
    drop(cas.ensure_blob(evictable_id).unwrap());

    let rep = cas.gc_sweep(&[]).unwrap();
    assert_eq!(rep.evicted_objects, 1, "only unreferenced remote blob evicted");
    assert!(!cas.object_path(ObjectKind::Blob, evictable_id).exists());
    assert!(cas.object_path(ObjectKind::Blob, pinned_id).exists(), "pinned CasFd kept");
    assert!(good_path.exists(), "local-only object must never be evicted");
    drop(held_fd);

    // Once unpinned, remote-cached blob becomes evictable.
    let rep2 = cas.gc_sweep(&[]).unwrap();
    assert_eq!(rep2.evicted_objects, 1);

    let _ = fs::remove_dir_all(&dir);
}

#[test]
fn prehydrator_warms_shared_cas_in_background() {
    let dir = temp_cas_dir("prehyd");
    let remote = MockRemote::new(0);
    let b1 = vec![1u8; 10_000];
    let b2 = vec![2u8; 10_000];
    let id1 = hash_blob(&b1);
    let id2 = hash_blob(&b2);
    remote.blobs.lock().insert(id1, b1);
    remote.blobs.lock().insert(id2, b2);

    let (root_id, root_bytes) = DirShardBuilder::encode(
        false,
        &[
            DirEntryInput::file_blob(b"a.bin".to_vec(), 0o644, 10_000, 1, id1),
            DirEntryInput::file_blob(b"b.bin".to_vec(), 0o644, 10_000, 2, id2),
        ],
    )
    .unwrap();
    remote.shards.lock().insert(root_id, root_bytes);

    let cas = CasStore::open(CasConfig::new(&dir), Arc::clone(&remote) as Arc<dyn ObjectFetcher>).unwrap();
    {
        let pre = Prehydrator::start(Arc::clone(&cas), 2);
        assert!(pre.enqueue(root_id, 2));
        // Drop joins workers after draining queue.
    }
    assert!(cas.object_path(ObjectKind::Blob, id1).exists());
    assert!(cas.object_path(ObjectKind::Blob, id2).exists());
    assert_eq!(remote.blob_fetches.load(Ordering::SeqCst), 2);
    let _ = fs::remove_dir_all(&dir);
}

#[test]
fn concurrent_gc_sweep_never_evicts_pinned_or_newly_published_local_objects() {
    let dir = temp_cas_dir("gc-race");
    let remote = MockRemote::new(0);

    let mut remote_ids = Vec::new();
    for i in 0..32u32 {
        let data = format!("remote-blob-{i:04}-payload").into_bytes();
        let id = hash_blob(&data);
        remote.blobs.lock().insert(id, data);
        remote_ids.push(id);
    }

    let mut cfg = CasConfig::new(&dir);
    cfg.durable_fsync = false;
    let cas = CasStore::open(cfg, Arc::clone(&remote) as Arc<dyn ObjectFetcher>).unwrap();

    let stop = Arc::new(AtomicBool::new(false));
    let published_ids = Arc::new(Mutex::new(Vec::<Hash256>::new()));

    // Thread 1: Hammer gc_sweep continuously.
    let cas_gc = Arc::clone(&cas);
    let stop_gc = Arc::clone(&stop);
    let gc_thread = thread::spawn(move || {
        let mut sweeps = 0usize;
        while !stop_gc.load(Ordering::Relaxed) {
            cas_gc.gc_sweep(&[]).unwrap();
            sweeps += 1;
        }
        sweeps
    });

    // Thread 2: Continuously publish local-only blobs and verify they remain on disk.
    let cas_pub = Arc::clone(&cas);
    let pub_ids_clone = Arc::clone(&published_ids);
    let pub_thread = thread::spawn(move || {
        for i in 0..120u32 {
            let data = format!("local-only-blob-{i:04}-content").into_bytes();
            let id = cas_pub.put_blob_bytes_local(&data).unwrap();
            assert!(
                cas_pub.object_path(ObjectKind::Blob, id).exists(),
                "newly published local-only blob {id} was evicted by concurrent gc_sweep"
            );
            pub_ids_clone.lock().push(id);
        }
    });

    // Thread 3: Continuously fault & hold CasFd pins on remote blobs and verify they stay on disk while pinned.
    let cas_pin = Arc::clone(&cas);
    let rids = remote_ids.clone();
    let pin_thread = thread::spawn(move || {
        for round in 0..4usize {
            for &id in &rids {
                let fd = cas_pin.ensure_blob(id).unwrap();
                assert!(
                    cas_pin.object_path(ObjectKind::Blob, id).exists(),
                    "pinned CasFd blob {id} (round {round}) was evicted while pin held"
                );
                // Keep pin briefly across concurrent GC sweeps.
                if round % 2 == 0 {
                    thread::yield_now();
                }
                assert!(
                    cas_pin.object_path(ObjectKind::Blob, id).exists(),
                    "pinned CasFd blob {id} disappeared before CasFd drop"
                );
                drop(fd);
            }
        }
    });

    pub_thread.join().unwrap();
    pin_thread.join().unwrap();
    stop.store(true, Ordering::Relaxed);
    let sweeps = gc_thread.join().unwrap();
    assert!(sweeps > 0, "expected at least one concurrent gc_sweep");

    // Final sweep: every local-only blob must still exist on disk.
    cas.gc_sweep(&[]).unwrap();
    for id in published_ids.lock().iter() {
        assert!(
            cas.object_path(ObjectKind::Blob, *id).exists(),
            "local-only blob {id} missing after final gc_sweep"
        );
    }

    let _ = fs::remove_dir_all(&dir);
}

#[test]
fn local_only_shards_preserve_transitive_children_during_gc_sweep() {
    let dir = temp_cas_dir("gc-local-children");
    let remote = MockRemote::new(0);

    // Remote-fetched chunk blob + remote-fetched child dir blob (NOT in local_only!).
    let chunk_data = vec![0xABu8; 64 * 1024];
    let chunk_id = hash_blob(&chunk_data);
    remote.blobs.lock().insert(chunk_id, chunk_data);

    let child_blob_data = vec![0xCDu8; 4096];
    let child_blob_id = hash_blob(&child_blob_data);
    remote.blobs.lock().insert(child_blob_id, child_blob_data);

    let (ext_id, ext_bytes) =
        ExtentShardBuilder::encode(64 * 1024, MIN_CHUNK_SIZE, &[chunk_id]).unwrap();
    remote.shards.lock().insert(ext_id, ext_bytes.clone());

    let (sub_id, sub_bytes) = DirShardBuilder::encode(
        false,
        &[
            DirEntryInput::file_chunked(b"chunked.bin".to_vec(), 0o644, 64 * 1024, 2, ext_id),
            DirEntryInput::file_blob(b"leaf.bin".to_vec(), 0o644, 4096, 1, child_blob_id),
        ],
    )
    .unwrap();
    remote.shards.lock().insert(sub_id, sub_bytes);

    let mut cfg = CasConfig::new(&dir);
    cfg.durable_fsync = false;
    let cas = CasStore::open(cfg, Arc::clone(&remote) as Arc<dyn ObjectFetcher>).unwrap();

    // Fault sub_id, ext_id, chunk_id, child_blob_id as evictable remote-cached objects.
    cas.ensure_dir_shard(sub_id).unwrap();
    cas.ensure_extent_shard(ext_id, Some(64 * 1024)).unwrap();
    drop(cas.ensure_blob(chunk_id).unwrap());
    drop(cas.ensure_blob(child_blob_id).unwrap());

    // Publish ONLY the parent DirShard as local-only (not pinned as a root).
    let (_parent_id, parent_bytes) = DirShardBuilder::encode(
        false,
        &[DirEntryInput::dir(b"sub".to_vec(), 0o755, 1, sub_id)],
    )
    .unwrap();
    cas.put_dir_shard_local(parent_bytes).unwrap();

    // Also test a standalone local-only ExtentShard referencing a remote-cached chunk blob.
    let chunk2_data = vec![0xEFu8; 64 * 1024];
    let chunk2_id = hash_blob(&chunk2_data);
    remote.blobs.lock().insert(chunk2_id, chunk2_data);
    drop(cas.ensure_blob(chunk2_id).unwrap());
    let (_ext2_id, ext2_bytes) =
        ExtentShardBuilder::encode(64 * 1024, MIN_CHUNK_SIZE, &[chunk2_id]).unwrap();
    cas.put_extent_shard_local(ext2_bytes).unwrap();

    // GC sweep must keep ALL transitive children of local-only DirShard & ExtentShard!
    let rep = cas.gc_sweep(&[]).unwrap();
    assert_eq!(rep.evicted_objects, 0);
    assert!(cas.object_path(ObjectKind::DirShard, sub_id).exists());
    assert!(cas.object_path(ObjectKind::ExtentShard, ext_id).exists());
    assert!(cas.object_path(ObjectKind::Blob, chunk_id).exists());
    assert!(cas.object_path(ObjectKind::Blob, child_blob_id).exists());
    assert!(cas.object_path(ObjectKind::Blob, chunk2_id).exists());

    let _ = fs::remove_dir_all(&dir);
}

#[test]
fn ensure_extent_shard_singleflight_validates_expected_file_size_per_caller() {
    let dir = temp_cas_dir("sf-ext-size");
    let remote = MockRemote::new(40);

    let chunk_id = hash_blob(&vec![0x11u8; 64 * 1024]);
    let actual_size = 64 * 1024u64;
    let wrong_size = actual_size + 123;

    // Direction 1: leader passes correct expected_file_size; coalesced waiter passes wrong size.
    let (ext1_id, ext1_bytes) =
        ExtentShardBuilder::encode(actual_size, MIN_CHUNK_SIZE, &[chunk_id]).unwrap();
    remote.shards.lock().insert(ext1_id, ext1_bytes);

    let mut cfg = CasConfig::new(&dir);
    cfg.durable_fsync = false;
    let cas = CasStore::open(cfg, Arc::clone(&remote) as Arc<dyn ObjectFetcher>).unwrap();

    let cas_l = Arc::clone(&cas);
    let leader = thread::spawn(move || cas_l.ensure_extent_shard(ext1_id, Some(actual_size)));
    thread::sleep(Duration::from_millis(10));
    let cas_w = Arc::clone(&cas);
    let waiter = thread::spawn(move || cas_w.ensure_extent_shard(ext1_id, Some(wrong_size)));

    let r_leader = leader.join().unwrap();
    let r_waiter = waiter.join().unwrap();
    assert!(r_leader.is_ok(), "leader with matching size must succeed");
    assert!(
        matches!(
            r_waiter,
            Err(CasError::Format(FormatError::FileSizeMismatch {
                expected,
                actual,
            })) if expected == wrong_size && actual == actual_size
        ),
        "coalesced waiter with mismatched size must get FileSizeMismatch, got {r_waiter:?}"
    );
    assert_eq!(remote.shard_fetches.load(Ordering::SeqCst), 1);

    // Direction 2: leader passes wrong expected_file_size; coalesced waiter passes correct size.
    let chunk2_id = hash_blob(&vec![0x22u8; 64 * 1024]);
    let (ext2_id, ext2_bytes) =
        ExtentShardBuilder::encode(actual_size, MIN_CHUNK_SIZE, &[chunk2_id]).unwrap();
    remote.shards.lock().insert(ext2_id, ext2_bytes);

    let cas_l2 = Arc::clone(&cas);
    let leader2 = thread::spawn(move || cas_l2.ensure_extent_shard(ext2_id, Some(wrong_size)));
    thread::sleep(Duration::from_millis(10));
    let cas_w2 = Arc::clone(&cas);
    let waiter2 = thread::spawn(move || cas_w2.ensure_extent_shard(ext2_id, Some(actual_size)));

    let r_leader2 = leader2.join().unwrap();
    let r_waiter2 = waiter2.join().unwrap();
    assert!(
        matches!(
            r_leader2,
            Err(CasError::Format(FormatError::FileSizeMismatch {
                expected,
                actual,
            })) if expected == wrong_size && actual == actual_size
        ),
        "leader with mismatched size must get FileSizeMismatch, got {r_leader2:?}"
    );
    assert!(
        r_waiter2.is_ok(),
        "coalesced waiter with matching size must succeed, got {r_waiter2:?}"
    );
    assert_eq!(remote.shard_fetches.load(Ordering::SeqCst), 2);

    let _ = fs::remove_dir_all(&dir);
}
