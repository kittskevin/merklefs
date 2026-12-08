use std::fs;
use std::io::{Read, Write};
use std::net::TcpStream;
use std::path::PathBuf;
use std::sync::Arc;
use std::thread;
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use merklefs_cas::{CasConfig, CasStore, MetaKind, NoopFetcher, ObjectKind};
use merklefs_cas_rpc::*;
use merklefs_format::*;

fn temp_dir(tag: &str) -> PathBuf {
    let ns = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap()
        .as_nanos();
    let p = std::env::temp_dir().join(format!(
        "merklefs-rpc-test-{tag}-{}-{ns}",
        std::process::id()
    ));
    fs::create_dir_all(&p).unwrap();
    p
}

#[test]
fn rpc_unix_and_tcp_roundtrip_closure_pin_cas_and_delta_push() {
    let tmp = temp_dir("e2e");
    let host_cas =
        CasStore::open(CasConfig::new(tmp.join("host-cas")), Arc::new(NoopFetcher)).unwrap();
    let client_a_cas =
        CasStore::open(CasConfig::new(tmp.join("a-cas")), Arc::new(NoopFetcher)).unwrap();

    // Start authenticated TCP server on ephemeral loopback port.
    let mut srv_cfg = ServerConfig::new(RpcEndpoint::Tcp("127.0.0.1:0".into()));
    srv_cfg.auth_token = Some("s3cr3t-token".into());
    let srv = CasRpcServer::start(srv_cfg, Arc::clone(&host_cas)).unwrap();
    let addr = srv.local_tcp_addr().unwrap().to_string();

    // Wrong token must fail PermissionDenied!
    let mut bad_cfg = ClientConfig::new(RpcEndpoint::Tcp(addr.clone()));
    bad_cfg.auth_token = Some("wrong-token".into());
    let bad_client = CasRpcClient::new(bad_cfg);
    assert!(matches!(
        bad_client.get_root("turn1"),
        Err(RpcError::Remote {
            code: WireErrCode::PermissionDenied,
            ..
        })
    ));

    // Authenticated client A pushes a tree with 2 subdirs + 200 KiB streamed blob + zero-byte blob.
    let mut good_cfg = ClientConfig::new(RpcEndpoint::Tcp(addr.clone()));
    good_cfg.auth_token = Some("s3cr3t-token".into());
    let client_a = CasRpcClient::new(good_cfg.clone());

    let big_data = vec![0x77u8; 200 * 1024];
    let big_id = client_a_cas.put_blob_bytes_local(&big_data).unwrap();
    let empty_id = client_a_cas.put_blob_bytes_local(&[]).unwrap();

    let sub1 = build_prolly_dir(
        &[DirEntryInput::file_blob(
            b"big.bin".to_vec(),
            0o644,
            big_data.len() as u64,
            1,
            big_id,
        )],
        client_a_cas.as_ref(),
    )
    .unwrap();
    let sub2 = build_prolly_dir(
        &[DirEntryInput::file_inline(
            b"small.txt".to_vec(),
            0o644,
            2,
            b"hello-rpc".to_vec(),
        )],
        client_a_cas.as_ref(),
    )
    .unwrap();
    let root_v1 = build_prolly_dir(
        &[
            DirEntryInput::dir(b"sub1".to_vec(), 0o755, 1, sub1),
            DirEntryInput::dir(b"sub2".to_vec(), 0o755, 2, sub2),
            DirEntryInput::file_blob(b"empty.bin".to_vec(), 0o644, 0, 3, empty_id),
        ],
        client_a_cas.as_ref(),
    )
    .unwrap();

    // Server MUST reject PUT_META before its children are uploaded (closure invariant!).
    let root_shard = client_a_cas.try_get_local_dir_shard(root_v1).unwrap();
    assert!(matches!(
        client_a.put_meta(MetaKind::DirShard, root_v1, root_shard.as_bytes()),
        Err(RpcError::Remote {
            code: WireErrCode::MissingChild,
            ..
        })
    ));

    // Full topological push_tree_delta uploads everything cleanly + pins `turn1`!
    let p1 = client_a
        .push_tree_delta(&client_a_cas, root_v1, Some("turn1"))
        .unwrap();
    assert_eq!(p1.blobs_uploaded, 2);
    assert_eq!(p1.shards_uploaded, 3);
    assert_eq!(client_a.get_root("turn1").unwrap(), Some(root_v1));

    // Path traversal pin names MUST be rejected!
    for evil in ["../escape", "a/b", "..", "/etc/passwd", ""] {
        assert!(matches!(
            client_a.pin_root_cas(evil, Hash256::ZERO, root_v1),
            Err(RpcError::Remote {
                code: WireErrCode::InvalidData,
                ..
            })
        ));
    }

    // CAS pin conflict: wrong expected_old must return Conflict!
    assert!(matches!(
        client_a.pin_root_cas("turn1", Hash256::ZERO, sub1),
        Err(RpcError::Remote {
            code: WireErrCode::Conflict,
            ..
        })
    ));

    // Update ONLY sub2 -> push_tree_delta MUST prune sub1 (0 blobs uploaded, only 2 shards)!
    let sub2_v2 = build_prolly_dir(
        &[DirEntryInput::file_inline(
            b"small.txt".to_vec(),
            0o644,
            3,
            b"updated-v2".to_vec(),
        )],
        client_a_cas.as_ref(),
    )
    .unwrap();
    let root_v2 = build_prolly_dir(
        &[
            DirEntryInput::dir(b"sub1".to_vec(), 0o755, 1, sub1),
            DirEntryInput::dir(b"sub2".to_vec(), 0o755, 3, sub2_v2),
            DirEntryInput::file_blob(b"empty.bin".to_vec(), 0o644, 0, 3, empty_id),
        ],
        client_a_cas.as_ref(),
    )
    .unwrap();
    let p2 = client_a
        .push_tree_delta(&client_a_cas, root_v2, Some("turn1"))
        .unwrap();
    assert!(p2.pruned_subtrees >= 1, "sub1 must be pruned via HAS_OBJECTS");
    assert_eq!(p2.blobs_uploaded, 0);
    assert_eq!(p2.shards_uploaded, 2);

    // Cold Client B with empty local CAS fetches root_v2 + big.bin + empty.bin lazily via ObjectFetcher!
    let client_b = CasRpcClient::new(good_cfg);
    let client_b_cas = CasStore::open(
        CasConfig::new(tmp.join("b-cas")),
        Arc::clone(&client_b) as Arc<dyn merklefs_cas::ObjectFetcher>,
    )
    .unwrap();
    assert_eq!(client_b.get_root("turn1").unwrap(), Some(root_v2));
    let fetched_root = client_b_cas.ensure_dir_shard(root_v2).unwrap();
    assert_eq!(fetched_root.entry_count(), 3);
    let fd_big = client_b_cas.ensure_blob(big_id).unwrap();
    assert_eq!(fd_big.size(), 200 * 1024);
    let fd_empty = client_b_cas.ensure_blob(empty_id).unwrap();
    assert_eq!(fd_empty.size(), 0);

    // Read-only server over Unix socket must reject PUT_META!
    let unix_sock = tmp.join("ro.sock");
    let mut ro_cfg = ServerConfig::new(RpcEndpoint::Unix(unix_sock.clone()));
    ro_cfg.read_only = true;
    let _ro_srv = CasRpcServer::start(ro_cfg, Arc::clone(&host_cas)).unwrap();
    let ro_client = CasRpcClient::new(ClientConfig::new(RpcEndpoint::Unix(unix_sock)));
    assert_eq!(
        ro_client
            .has_objects(&[(ObjectKind::DirShard, root_v2)])
            .unwrap(),
        vec![true]
    );
    assert!(matches!(
        ro_client.put_meta(MetaKind::DirShard, root_v2, fetched_root.as_bytes()),
        Err(RpcError::Remote {
            code: WireErrCode::ReadOnly,
            ..
        })
    ));

    drop(srv);
    let _ = fs::remove_dir_all(&tmp);
}

#[test]
fn unauthenticated_loopback_tcp_rejected_by_default_and_per_token_principals_isolated() {
    let tmp = temp_dir("tcp-auth-iso");
    let host_cas =
        CasStore::open(CasConfig::new(tmp.join("host-cas")), Arc::new(NoopFetcher)).unwrap();

    // 1. Default TCP config without any auth token must fail closed at server startup.
    let unauth_cfg = ServerConfig::new(RpcEndpoint::Tcp("127.0.0.1:0".into()));
    assert!(
        CasRpcServer::start(unauth_cfg, Arc::clone(&host_cas)).is_err(),
        "TCP server without auth tokens must fail closed by default"
    );

    // 2. Configure two distinct tokens mapped to distinct principals.
    let mut srv_cfg = ServerConfig::new(RpcEndpoint::Tcp("127.0.0.1:0".into()));
    srv_cfg
        .token_principals
        .insert("tok-alice-secret".into(), "alice".into());
    srv_cfg
        .token_principals
        .insert("tok-bob-secret".into(), "bob".into());
    let srv = CasRpcServer::start(srv_cfg, Arc::clone(&host_cas)).unwrap();
    let addr = srv.local_tcp_addr().unwrap().to_string();

    // Unauthenticated loopback client (no token) must be rejected with PermissionDenied.
    let no_tok_client = CasRpcClient::new(ClientConfig::new(RpcEndpoint::Tcp(addr.clone())));
    assert!(matches!(
        no_tok_client.get_root("main"),
        Err(RpcError::Remote {
            code: WireErrCode::PermissionDenied,
            ..
        })
    ));

    // Seed two valid DirShards on host CAS so both principals can pin roots.
    let (root_a, bytes_a) = DirShardBuilder::encode(
        false,
        &[DirEntryInput::file_inline(
            b"a.txt".to_vec(),
            0o644,
            1,
            b"alice".to_vec(),
        )],
    )
    .unwrap();
    host_cas.put_dir_shard_local(bytes_a).unwrap();

    let (root_b, bytes_b) = DirShardBuilder::encode(
        false,
        &[DirEntryInput::file_inline(
            b"b.txt".to_vec(),
            0o644,
            1,
            b"bob".to_vec(),
        )],
    )
    .unwrap();
    host_cas.put_dir_shard_local(bytes_b).unwrap();

    let mut cfg_a = ClientConfig::new(RpcEndpoint::Tcp(addr.clone()));
    cfg_a.auth_token = Some("tok-alice-secret".into());
    let client_a = CasRpcClient::new(cfg_a);

    let mut cfg_b = ClientConfig::new(RpcEndpoint::Tcp(addr.clone()));
    cfg_b.auth_token = Some("tok-bob-secret".into());
    let client_b = CasRpcClient::new(cfg_b);

    // Alice pins "shared-name" -> Bob MUST NOT see Alice's pin and can independently pin the same name.
    client_a
        .pin_root_cas("shared-name", Hash256::ZERO, root_a)
        .unwrap();
    assert_eq!(client_a.get_root("shared-name").unwrap(), Some(root_a));
    assert_eq!(
        client_b.get_root("shared-name").unwrap(),
        None,
        "Client B must not see Client A's principal-scoped root pin"
    );

    // Bob pinning "shared-name" with expected_old=ZERO succeeds in Bob's own namespace and never overwrites Alice!
    client_b
        .pin_root_cas("shared-name", Hash256::ZERO, root_b)
        .unwrap();
    assert_eq!(client_b.get_root("shared-name").unwrap(), Some(root_b));
    assert_eq!(
        client_a.get_root("shared-name").unwrap(),
        Some(root_a),
        "Client B's pin must not overwrite Client A's pin"
    );

    // 3. Explicit allow_unauthenticated_tcp_loopback opt-in works on loopback when intended.
    let mut opt_in_cfg = ServerConfig::new(RpcEndpoint::Tcp("127.0.0.1:0".into()));
    opt_in_cfg.allow_unauthenticated_tcp_loopback = true;
    let opt_in_srv = CasRpcServer::start(opt_in_cfg, Arc::clone(&host_cas)).unwrap();
    let opt_in_addr = opt_in_srv.local_tcp_addr().unwrap().to_string();
    let opt_in_client = CasRpcClient::new(ClientConfig::new(RpcEndpoint::Tcp(opt_in_addr)));
    assert_eq!(
        opt_in_client
            .has_objects(&[(ObjectKind::DirShard, root_a)])
            .unwrap(),
        vec![true]
    );

    drop(opt_in_srv);
    drop(srv);
    let _ = fs::remove_dir_all(&tmp);
}

#[test]
fn slowloris_preauth_connection_disconnected_at_monotonic_deadline() {
    let tmp = temp_dir("slowloris");
    let host_cas =
        CasStore::open(CasConfig::new(tmp.join("host-cas")), Arc::new(NoopFetcher)).unwrap();

    let mut srv_cfg = ServerConfig::new(RpcEndpoint::Tcp("127.0.0.1:0".into()));
    srv_cfg.auth_token = Some("deadline-tok".into());
    srv_cfg.preauth_timeout = Duration::from_millis(220);
    let srv = CasRpcServer::start(srv_cfg, Arc::clone(&host_cas)).unwrap();
    let addr = srv.local_tcp_addr().unwrap();

    // Drip 1 byte every 35ms (much shorter than the 220ms deadline!).
    // A naive per-read SO_RCVTIMEO would reset on each byte and let 24 bytes take 840ms+.
    // A true monotonic handshake deadline MUST disconnect near ~220ms.
    let mut raw = TcpStream::connect(addr).unwrap();
    raw.set_nodelay(true).unwrap();
    raw.set_read_timeout(Some(Duration::from_millis(5))).unwrap();
    let header_stub = proto::FrameHeader {
        op: proto::OP_HELLO,
        flags: proto::FLAG_EOF,
        req_id: 1,
        payload_len: 16,
    }
    .encode();

    let started = Instant::now();
    let mut disconnected = false;
    for &byte in &header_stub {
        if raw.write_all(&[byte]).is_err() {
            disconnected = true;
            break;
        }
        let mut probe = [0u8; 1];
        match raw.read(&mut probe) {
            Ok(0) => {
                disconnected = true;
                break;
            }
            Err(e)
                if e.kind() != std::io::ErrorKind::WouldBlock
                    && e.kind() != std::io::ErrorKind::TimedOut =>
            {
                disconnected = true;
                break;
            }
            _ => {}
        }
        if started.elapsed() > Duration::from_millis(750) {
            break;
        }
        thread::sleep(Duration::from_millis(35));
    }

    // If write still buffered before RST/FIN propagated, read until EOF bounded by short timeout.
    if !disconnected {
        raw.set_read_timeout(Some(Duration::from_millis(300))).unwrap();
        let mut buf = [0u8; 16];
        match raw.read(&mut buf) {
            Ok(0) | Err(_) => disconnected = true,
            Ok(_) => {}
        }
    }
    let elapsed = started.elapsed();
    assert!(disconnected, "slowloris peer must be disconnected by server");
    assert!(
        elapsed < Duration::from_millis(700),
        "slowloris peer stayed open too long ({elapsed:?}); monotonic preauth deadline not enforced"
    );

    drop(srv);
    let _ = fs::remove_dir_all(&tmp);
}

#[test]
fn transient_aborted_connections_do_not_kill_accept_loop() {
    let tmp = temp_dir("accept-resilience");
    let host_cas =
        CasStore::open(CasConfig::new(tmp.join("host-cas")), Arc::new(NoopFetcher)).unwrap();

    let mut srv_cfg = ServerConfig::new(RpcEndpoint::Tcp("127.0.0.1:0".into()));
    srv_cfg.auth_token = Some("resilient-tok".into());
    srv_cfg.preauth_timeout = Duration::from_millis(150);
    let srv = CasRpcServer::start(srv_cfg, Arc::clone(&host_cas)).unwrap();
    let addr = srv.local_tcp_addr().unwrap();

    // Rapidly connect and drop/reset peers without sending valid frames (including RST via SO_LINGER=0).
    for i in 0..10 {
        if let Ok(mut s) = TcpStream::connect(addr) {
            if i % 2 == 0 {
                use std::os::fd::AsRawFd;
                let linger = libc::linger {
                    l_onoff: 1,
                    l_linger: 0,
                };
                unsafe {
                    libc::setsockopt(
                        s.as_raw_fd(),
                        libc::SOL_SOCKET,
                        libc::SO_LINGER,
                        (&linger as *const libc::linger) as *const libc::c_void,
                        std::mem::size_of::<libc::linger>() as libc::socklen_t,
                    );
                }
            } else {
                let _ = s.write_all(b"GARB");
            }
            drop(s);
        }
    }

    // Subsequent legitimate client MUST still succeed cleanly.
    let mut ccfg = ClientConfig::new(RpcEndpoint::Tcp(addr.to_string()));
    ccfg.auth_token = Some("resilient-tok".into());
    let client = CasRpcClient::new(ccfg);
    let (root_id, root_bytes) = DirShardBuilder::encode(false, &[]).unwrap();
    host_cas.put_dir_shard_local(root_bytes).unwrap();
    assert_eq!(
        client
            .has_objects(&[(ObjectKind::DirShard, root_id)])
            .unwrap(),
        vec![true]
    );

    drop(srv);
    let _ = fs::remove_dir_all(&tmp);
}
