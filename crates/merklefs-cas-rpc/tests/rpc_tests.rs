use std::fs;
use std::path::PathBuf;
use std::sync::Arc;
use std::time::{SystemTime, UNIX_EPOCH};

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
