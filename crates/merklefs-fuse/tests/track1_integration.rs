//! Track 1 Live Linux 6.18 Integration Tests:
//! 1. Cross-host lazy sandbox flow: Host CAS RPC -> Cold Sandbox A -> edits -> SNAPSHOT + delta push -> Cold Sandbox B
//! 2. Off-ring AsyncFaultPool isolation (`ClassicAsync`): 150ms slow remote misses never block cached reads

use std::fs;
use std::path::PathBuf;
use std::sync::Arc;
use std::thread;
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use merklefs_cas::{CasConfig, CasStore, NoopFetcher, ObjectFetcher, ObjectKind};
use merklefs_cas_rpc::{CasRpcClient, CasRpcServer, ClientConfig, RpcEndpoint, ServerConfig};
use merklefs_fs::{ingest_dir, MountConfig, MountInstance};
use merklefs_fuse::{mount_merklefs, FuseMountOptions, FuseTransportMode};

fn temp_dir(tag: &str) -> PathBuf {
    let ns = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap()
        .as_nanos();
    let p = std::env::temp_dir().join(format!(
        "merklefs-t1-test-{tag}-{}-{ns}",
        std::process::id()
    ));
    fs::create_dir_all(&p).unwrap();
    p
}

#[test]
fn cross_host_lazy_sandbox_snapshot_push_and_cold_clone() {
    let _ = fs::write("/sys/module/fuse/parameters/enable_uring", "1");
    let tmp = temp_dir("xhost");

    // 1. Ingest initial repo into Host CAS and start merklefs-casd RPC server.
    let src = tmp.join("src");
    fs::create_dir_all(src.join("cold_sub")).unwrap();
    fs::create_dir_all(src.join("hot_sub")).unwrap();
    let cold_blob = vec![0x99u8; 32 * 1024];
    fs::write(src.join("cold_sub/untouched.bin"), &cold_blob).unwrap();
    fs::write(src.join("hot_sub/edit_me.txt"), b"v0").unwrap();

    let host_cas =
        CasStore::open(CasConfig::new(tmp.join("host-cas")), Arc::new(NoopFetcher)).unwrap();
    let ing = ingest_dir(&host_cas, &src).unwrap();
    let cold_blob_id = merklefs_format::hash_blob(&cold_blob);

    let mut srv_cfg = ServerConfig::new(RpcEndpoint::Tcp("127.0.0.1:0".into()));
    srv_cfg.auth_token = Some("t1-tok".into());
    let srv = CasRpcServer::start(srv_cfg, Arc::clone(&host_cas)).unwrap();
    let addr = srv.local_tcp_addr().unwrap().to_string();

    // 2. Sandbox A starts with a completely EMPTY local CAS pointing at Host CAS.
    let mut ccfg = ClientConfig::new(RpcEndpoint::Tcp(addr));
    ccfg.auth_token = Some("t1-tok".into());
    let rpc_a = CasRpcClient::new(ccfg.clone());
    let cas_a = CasStore::open(
        CasConfig::new(tmp.join("cas-a")),
        Arc::clone(&rpc_a) as Arc<dyn ObjectFetcher>,
    )
    .unwrap();

    let mnt_a_dir = tmp.join("mnt-a");
    fs::create_dir_all(&mnt_a_dir).unwrap();
    let inst_a = MountInstance::new(
        MountConfig {
            mount_id: "sb-a".into(),
            root_shard_id: ing.root_shard_id,
            scratch_root: tmp.join("scratch-a"),
            read_only: false,
        },
        Arc::clone(&cas_a),
    )
    .unwrap();
    let handle_a = mount_merklefs(Arc::clone(&inst_a), &mnt_a_dir, FuseMountOptions::default()).unwrap();
    thread::sleep(Duration::from_millis(40));

    // Lazy proof: untouched 32K blob MUST NOT be in Sandbox A's local CAS yet!
    assert!(!cas_a.object_path(ObjectKind::Blob, cold_blob_id).exists());

    // Edit hot_sub/edit_me.txt and add a new file.
    assert_eq!(fs::read(mnt_a_dir.join("hot_sub/edit_me.txt")).unwrap(), b"v0");
    fs::write(mnt_a_dir.join("hot_sub/edit_me.txt"), b"v1-from-sandbox-a").unwrap();
    fs::write(mnt_a_dir.join("hot_sub/new.txt"), b"hello-sandbox-b").unwrap();

    // Snapshot locally and push ONLY the delta back to Host CAS!
    let snap = inst_a.snapshot(Some("turn1")).unwrap();
    let push = rpc_a
        .push_tree_delta(&cas_a, snap.new_root_shard_id, Some("turn1"))
        .unwrap();
    assert!(push.pruned_subtrees >= 1, "cold_sub must be pruned on push");
    assert_eq!(push.blobs_uploaded, 0, "inline edits need 0 blob uploads");
    assert_eq!(push.shards_uploaded, 2, "only hot_sub + root uploaded");

    // 3. Sandbox B starts with a completely EMPTY local CAS and resolves pin `turn1`!
    let rpc_b = CasRpcClient::new(ccfg);
    let pinned_root = rpc_b.get_root("turn1").unwrap().expect("turn1 pinned");
    assert_eq!(pinned_root, snap.new_root_shard_id);

    let cas_b = CasStore::open(
        CasConfig::new(tmp.join("cas-b")),
        Arc::clone(&rpc_b) as Arc<dyn ObjectFetcher>,
    )
    .unwrap();
    let mnt_b_dir = tmp.join("mnt-b");
    fs::create_dir_all(&mnt_b_dir).unwrap();
    let inst_b = MountInstance::new(
        MountConfig {
            mount_id: "sb-b".into(),
            root_shard_id: pinned_root,
            scratch_root: tmp.join("scratch-b"),
            read_only: true,
        },
        Arc::clone(&cas_b),
    )
    .unwrap();
    let handle_b = mount_merklefs(Arc::clone(&inst_b), &mnt_b_dir, FuseMountOptions::default()).unwrap();
    thread::sleep(Duration::from_millis(40));

    assert_eq!(
        fs::read(mnt_b_dir.join("hot_sub/edit_me.txt")).unwrap(),
        b"v1-from-sandbox-a"
    );
    assert_eq!(
        fs::read(mnt_b_dir.join("hot_sub/new.txt")).unwrap(),
        b"hello-sandbox-b"
    );
    // Still lazy on Sandbox B until touched!
    assert!(!cas_b.object_path(ObjectKind::Blob, cold_blob_id).exists());
    assert_eq!(fs::read(mnt_b_dir.join("cold_sub/untouched.bin")).unwrap(), cold_blob);
    assert!(cas_b.object_path(ObjectKind::Blob, cold_blob_id).exists());

    drop(handle_b);
    drop(handle_a);
    drop(srv);
    let _ = fs::remove_dir_all(&tmp);
}

#[test]
fn off_ring_async_fault_pool_isolates_cached_reads_from_slow_remote_misses() {
    let tmp = temp_dir("async-iso");
    let src = tmp.join("src");
    fs::create_dir_all(&src).unwrap();
    fs::write(src.join("fast.txt"), b"fast-cached-payload").unwrap();
    for i in 0..8 {
        fs::write(src.join(format!("slow_{i}.bin")), vec![(i + 1) as u8; 32 * 1024]).unwrap();
    }

    let host_cas =
        CasStore::open(CasConfig::new(tmp.join("host-cas")), Arc::new(NoopFetcher)).unwrap();
    let ing = ingest_dir(&host_cas, &src).unwrap();

    // Inject 150 ms artificial latency on every remote GET_*!
    let mut srv_cfg = ServerConfig::new(RpcEndpoint::Tcp("127.0.0.1:0".into()));
    srv_cfg.auth_token = Some("async-iso-tok".into());
    srv_cfg.inject_get_delay = Some(Duration::from_millis(150));
    let srv = CasRpcServer::start(srv_cfg, Arc::clone(&host_cas)).unwrap();
    let addr = srv.local_tcp_addr().unwrap().to_string();

    let mut ccfg = ClientConfig::new(RpcEndpoint::Tcp(addr));
    ccfg.auth_token = Some("async-iso-tok".into());
    let rpc = CasRpcClient::new(ccfg);
    let local_cas = CasStore::open(
        CasConfig::new(tmp.join("local-cas")),
        Arc::clone(&rpc) as Arc<dyn ObjectFetcher>,
    )
    .unwrap();

    let mnt_dir = tmp.join("mnt");
    fs::create_dir_all(&mnt_dir).unwrap();
    let inst = MountInstance::new(
        MountConfig {
            mount_id: "async-iso".into(),
            root_shard_id: ing.root_shard_id,
            scratch_root: tmp.join("scratch"),
            read_only: true,
        },
        Arc::clone(&local_cas),
    )
    .unwrap();
    let mut opts = FuseMountOptions::default();
    opts.transport = FuseTransportMode::ClassicAsync;
    opts.async_workers = 16;
    let handle = mount_merklefs(Arc::clone(&inst), &mnt_dir, opts).unwrap();
    thread::sleep(Duration::from_millis(40));

    // Warm root shard + inline fast.txt once.
    assert_eq!(fs::read(mnt_dir.join("fast.txt")).unwrap(), b"fast-cached-payload");

    // Launch 8 slow remote misses in parallel while hammering fast.txt!
    let mut slow_threads = Vec::new();
    for i in 0..8 {
        let p = mnt_dir.join(format!("slow_{i}.bin"));
        slow_threads.push(thread::spawn(move || {
            let data = fs::read(&p).unwrap();
            assert_eq!(data.len(), 32 * 1024);
        }));
    }

    thread::sleep(Duration::from_millis(20));
    let mut fast_lat_us = Vec::with_capacity(50);
    for _ in 0..50 {
        let t0 = Instant::now();
        assert_eq!(fs::read(mnt_dir.join("fast.txt")).unwrap(), b"fast-cached-payload");
        fast_lat_us.push(t0.elapsed().as_micros() as u64);
    }
    for t in slow_threads {
        t.join().unwrap();
    }
    fast_lat_us.sort_unstable();
    let p99_us = fast_lat_us[(fast_lat_us.len() * 99) / 100];
    assert!(
        p99_us < 20_000,
        "cached /fast.txt p99 ({p99_us} us) must NOT stall behind 150ms remote misses"
    );

    drop(handle);
    drop(srv);
    let _ = fs::remove_dir_all(&tmp);
}
