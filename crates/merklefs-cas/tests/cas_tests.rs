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
