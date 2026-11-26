//! Trusted host / regional CAS RPC server (`CasRpcServer`).
//!
//! Security & integrity invariants:
//! - Strictly content-addressed: never parses guest paths or symlinks.
//! - Mandatory `OP_HELLO` handshake with 5s deadline & 4 KiB pre-auth frame cap.
//! - Principal-scoped compare-and-swap root pins (`roots/<principal>/<name>.root`).
//! - Server-side closure enforcement on `OP_PUT_META` (`MissingChild` on incomplete subtree).
//! - Active per-connection GC pin leases (`GcPinGuard`) + global staging byte cap.

use std::io::{self, Read, Write};
use std::net::SocketAddr;
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};
use std::sync::Arc;
use std::thread;
use std::time::Duration;

use merklefs_cas::{CasError, CasStore, GcPinGuard, MetaKind, ObjectKind};
use merklefs_format::Hash256;

use crate::proto::*;
use crate::transport::{PeerIdentity, RpcEndpoint, RpcListener, RpcStream};

#[derive(Debug, Clone)]
pub struct ServerConfig {
    pub endpoint: RpcEndpoint,
    pub read_only: bool,
    pub auth_token: Option<String>,
    /// Allowed guest CIDs when binding `AF_VSOCK` (empty = deny all vsock peers!).
    pub allowed_vsock_cids: Vec<u32>,
    pub max_conns: usize,
    pub max_global_staging_bytes: u64,
    pub io_timeout: Duration,
    /// Optional artificial latency injected on `GET_*` for async fault-isolation testing.
    pub inject_get_delay: Option<Duration>,
}

impl ServerConfig {
    pub fn new(endpoint: RpcEndpoint) -> Self {
        Self {
            endpoint,
            read_only: false,
            auth_token: None,
            allowed_vsock_cids: Vec::new(),
            max_conns: 256,
            max_global_staging_bytes: 256 * 1024 * 1024,
            io_timeout: Duration::from_secs(30),
            inject_get_delay: None,
        }
    }
}

pub struct CasRpcServerHandle {
    stop: Arc<AtomicBool>,
    local_tcp_addr: Option<SocketAddr>,
    accept_thread: Option<thread::JoinHandle<()>>,
}

impl CasRpcServerHandle {
    pub fn local_tcp_addr(&self) -> Option<SocketAddr> {
        self.local_tcp_addr
    }
}

impl Drop for CasRpcServerHandle {
    fn drop(&mut self) {
        self.stop.store(true, Ordering::SeqCst);
        if let Some(t) = self.accept_thread.take() {
            let _ = t.join();
        }
    }
}

pub struct CasRpcServer;

impl CasRpcServer {
    pub fn start(cfg: ServerConfig, cas: Arc<CasStore>) -> io::Result<CasRpcServerHandle> {
        let listener = RpcListener::bind(&cfg.endpoint)?;
        let local_tcp_addr = listener.local_tcp_addr();
        let stop = Arc::new(AtomicBool::new(false));
        let stop_bg = Arc::clone(&stop);
        let active_conns = Arc::new(AtomicUsize::new(0));
        let staging_bytes = Arc::new(AtomicU64::new(0));
        let cfg = Arc::new(cfg);

        let accept_thread = thread::Builder::new()
            .name("merklefs-casd-accept".into())
            .spawn(move || {
                while !stop_bg.load(Ordering::Acquire) {
                    match listener.accept() {
                        Ok((stream, peer)) => {
                            if active_conns.load(Ordering::Acquire) >= cfg.max_conns {
                                stream.shutdown_both();
                                continue;
                            }
                            active_conns.fetch_add(1, Ordering::AcqRel);
                            let cas_c = Arc::clone(&cas);
                            let cfg_c = Arc::clone(&cfg);
                            let stop_c = Arc::clone(&stop_bg);
                            let conns_c = Arc::clone(&active_conns);
                            let stage_c = Arc::clone(&staging_bytes);
                            let _ = thread::Builder::new()
                                .name("merklefs-casd-conn".into())
                                .spawn(move || {
                                    let _ = handle_conn(
                                        stream, peer, cas_c, cfg_c, stop_c, stage_c,
                                    );
                                    conns_c.fetch_sub(1, Ordering::AcqRel);
                                });
                        }
                        Err(e) if e.kind() == io::ErrorKind::WouldBlock => {
                            thread::sleep(Duration::from_millis(5));
                        }
                        Err(_) => break,
                    }
                }
            })?;

        Ok(CasRpcServerHandle {
            stop,
            local_tcp_addr,
            accept_thread: Some(accept_thread),
        })
    }
}

fn send_err(
    stream: &mut RpcStream,
    req_id: u64,
    code: WireErrCode,
    msg: &str,
) -> Result<(), RpcError> {
    let payload = encode_err_payload(code, msg);
    write_frame(stream, OP_RESP_ERR, FLAG_EOF, req_id, &payload)?;
    stream.flush()?;
    Ok(())
}

fn authorize_peer(
    peer: &PeerIdentity,
    token: &[u8],
    cfg: &ServerConfig,
) -> Result<String, &'static str> {
    match peer {
        PeerIdentity::UnixUid(uid) => {
            let my_uid = unsafe { libc::geteuid() };
            if *uid != 0 && *uid != my_uid {
                return Err("unauthorized unix peer uid");
            }
            if let Some(ref expected) = cfg.auth_token {
                if !constant_time_eq(token, expected.as_bytes()) {
                    return Err("invalid auth token");
                }
            }
            Ok(peer.principal_name())
        }
        PeerIdentity::VsockCid(cid) => {
            if !cfg.allowed_vsock_cids.contains(cid) {
                return Err("vsock cid not in allowlist");
            }
            if let Some(ref expected) = cfg.auth_token {
                if !constant_time_eq(token, expected.as_bytes()) {
                    return Err("invalid auth token");
                }
            }
            Ok(peer.principal_name())
        }
        PeerIdentity::TcpAddr(_) => {
            // Default-deny non-loopback TCP unless an explicit auth token is configured and matched!
            if let Some(ref expected) = cfg.auth_token {
                if !constant_time_eq(token, expected.as_bytes()) {
                    return Err("invalid auth token");
                }
                Ok(peer.principal_name())
            } else if peer.is_loopback_tcp() {
                Ok("tcp-local".to_string())
            } else {
                Err("remote TCP denied without auth_token")
            }
        }
    }
}

fn handle_conn(
    mut stream: RpcStream,
    peer: PeerIdentity,
    cas: Arc<CasStore>,
    cfg: Arc<ServerConfig>,
    stop: Arc<AtomicBool>,
    global_staging: Arc<AtomicU64>,
) -> Result<(), RpcError> {
    // 1. Mandatory OP_HELLO handshake with 5s deadline & 4 KiB cap.
    stream.set_timeouts(Duration::from_secs(5))?;
    let (hello_hdr, hello_payload) = read_frame(&mut stream, MAX_PREAUTH_FRAME)?;
    if hello_hdr.op != OP_HELLO || hello_payload.len() < 2 {
        let _ = send_err(
            &mut stream,
            hello_hdr.req_id,
            WireErrCode::PermissionDenied,
            "OP_HELLO required first",
        );
        return Ok(());
    }
    let tok_len = u16::from_le_bytes(hello_payload[0..2].try_into().unwrap()) as usize;
    if hello_payload.len() != 2 + tok_len {
        let _ = send_err(
            &mut stream,
            hello_hdr.req_id,
            WireErrCode::InvalidData,
            "malformed OP_HELLO payload",
        );
        return Ok(());
    }
    let principal = match authorize_peer(&peer, &hello_payload[2..], &cfg) {
        Ok(p) => p,
        Err(reason) => {
            let _ = send_err(&mut stream, hello_hdr.req_id, WireErrCode::PermissionDenied, reason);
            return Ok(());
        }
    };

    let mut caps = SERVER_CAP_TRIGRAM_INDEX;
    if !cfg.read_only {
        caps |= SERVER_CAP_WRITABLE;
    }
    write_frame(
        &mut stream,
        OP_RESP_OK,
        FLAG_EOF,
        hello_hdr.req_id,
        &caps.to_le_bytes(),
    )?;
    stream.flush()?;

    // Switch to normal progress timeout after auth succeeds.
    stream.set_timeouts(cfg.io_timeout)?;
    let mut upload_leases: Vec<GcPinGuard> = Vec::new();

    while !stop.load(Ordering::Acquire) {
        let (hdr, payload) = match read_frame(&mut stream, MAX_FRAME_PAYLOAD) {
            Ok(v) => v,
            Err(RpcError::Io(ref e))
                if e.kind() == io::ErrorKind::UnexpectedEof
                    || e.kind() == io::ErrorKind::ConnectionReset =>
            {
                break;
            }
            Err(e) => return Err(e),
        };

        match hdr.op {
            OP_GET_META => {
                if payload.len() != 33 {
                    send_err(&mut stream, hdr.req_id, WireErrCode::InvalidData, "expected 33B")?;
                    continue;
                }
                if let Some(delay) = cfg.inject_get_delay {
                    thread::sleep(delay);
                }
                let kind = meta_kind_from_u8(payload[0])?;
                let id = Hash256(payload[1..33].try_into().unwrap());
                let res = match kind {
                    MetaKind::DirShard => cas.ensure_dir_shard(id).map(|s| s.as_bytes().to_vec()),
                    MetaKind::ExtentShard => {
                        let path = cas.object_path(ObjectKind::ExtentShard, id);
                        cas.ensure_extent_shard(id, None)
                            .and_then(|_| std::fs::read(&path).map_err(CasError::Io))
                    }
                };
                match res {
                    Ok(bytes) => {
                        write_frame(&mut stream, OP_RESP_OK, FLAG_EOF, hdr.req_id, &bytes)?;
                        stream.flush()?;
                    }
                    Err(CasError::NotFound(_)) => {
                        send_err(&mut stream, hdr.req_id, WireErrCode::NotFound, "not found")?;
                    }
                    Err(e) => {
                        send_err(&mut stream, hdr.req_id, WireErrCode::Internal, &e.to_string())?;
                    }
                }
            }
            OP_GET_BLOB => {
                if payload.len() != 32 {
                    send_err(&mut stream, hdr.req_id, WireErrCode::InvalidData, "expected 32B")?;
                    continue;
                }
                if let Some(delay) = cfg.inject_get_delay {
                    thread::sleep(delay);
                }
                let id = Hash256(payload[0..32].try_into().unwrap());
                match cas.ensure_blob(id) {
                    Ok(cas_fd) => {
                        let total_len = cas_fd.size();
                        if total_len > MAX_BLOB_BYTES {
                            send_err(&mut stream, hdr.req_id, WireErrCode::TooLarge, "blob too large")?;
                            continue;
                        }
                        let head_flags = if total_len == 0 { FLAG_EOF } else { 0 };
                        write_frame(
                            &mut stream,
                            OP_RESP_BLOB_HEAD,
                            head_flags,
                            hdr.req_id,
                            &total_len.to_le_bytes(),
                        )?;
                        if total_len > 0 {
                            let mut f = cas_fd.try_clone_file()?;
                            let mut buf = vec![0u8; STREAM_CHUNK_BYTES];
                            let mut sent = 0u64;
                            while sent < total_len {
                                let want = ((total_len - sent) as usize).min(buf.len());
                                let n = f.read(&mut buf[..want])?;
                                if n == 0 {
                                    return Err(RpcError::Protocol("unexpected EOF reading CAS blob"));
                                }
                                sent += n as u64;
                                let cflags = if sent == total_len { FLAG_EOF } else { 0 };
                                write_frame(
                                    &mut stream,
                                    OP_RESP_CHUNK,
                                    cflags,
                                    hdr.req_id,
                                    &buf[..n],
                                )?;
                            }
                        }
                        stream.flush()?;
                    }
                    Err(CasError::NotFound(_)) => {
                        send_err(&mut stream, hdr.req_id, WireErrCode::NotFound, "not found")?;
                    }
                    Err(e) => {
                        send_err(&mut stream, hdr.req_id, WireErrCode::Internal, &e.to_string())?;
                    }
                }
            }
            OP_HAS_OBJECTS => {
                if payload.len() < 4 {
                    send_err(&mut stream, hdr.req_id, WireErrCode::InvalidData, "short HAS")?;
                    continue;
                }
                let count = u32::from_le_bytes(payload[0..4].try_into().unwrap()) as usize;
                if count > MAX_HAS_BATCH || payload.len() != 4 + count * 33 {
                    send_err(
                        &mut stream,
                        hdr.req_id,
                        WireErrCode::InvalidData,
                        "invalid HAS batch size",
                    )?;
                    continue;
                }
                let mut bitset = vec![0u8; count.div_ceil(8)];
                for i in 0..count {
                    let off = 4 + i * 33;
                    let kind = object_kind_from_u8(payload[off])?;
                    let id = Hash256(payload[off + 1..off + 33].try_into().unwrap());
                    if cas.is_object_complete(kind, id) {
                        bitset[i / 8] |= 1u8 << (i % 8);
                    }
                }
                write_frame(&mut stream, OP_RESP_OK, FLAG_EOF, hdr.req_id, &bitset)?;
                stream.flush()?;
            }
            OP_PUT_META => {
                if cfg.read_only {
                    send_err(&mut stream, hdr.req_id, WireErrCode::ReadOnly, "server is read-only")?;
                    continue;
                }
                if payload.len() < 33 {
                    send_err(&mut stream, hdr.req_id, WireErrCode::InvalidData, "short PUT_META")?;
                    continue;
                }
                let kind = meta_kind_from_u8(payload[0])?;
                let expected_id = Hash256(payload[1..33].try_into().unwrap());
                let raw = payload[33..].to_vec();
                let res = match kind {
                    MetaKind::DirShard => {
                        cas.put_dir_shard_checked(expected_id, raw).map(|_| ObjectKind::DirShard)
                    }
                    MetaKind::ExtentShard => cas
                        .put_extent_shard_checked(expected_id, raw)
                        .map(|_| ObjectKind::ExtentShard),
                };
                match res {
                    Ok(okind) => {
                        upload_leases.push(cas.pin_object_lease(okind, expected_id));
                        write_frame(&mut stream, OP_RESP_OK, FLAG_EOF, hdr.req_id, &[])?;
                        stream.flush()?;
                    }
                    Err(CasError::MissingChild(cid)) => {
                        send_err(
                            &mut stream,
                            hdr.req_id,
                            WireErrCode::MissingChild,
                            &format!("missing child {cid}"),
                        )?;
                    }
                    Err(CasError::Format(fe)) => {
                        send_err(&mut stream, hdr.req_id, WireErrCode::InvalidData, &fe.to_string())?;
                    }
                    Err(CasError::DigestMismatch { .. }) => {
                        send_err(&mut stream, hdr.req_id, WireErrCode::InvalidData, "digest mismatch")?;
                    }
                    Err(e) => {
                        send_err(&mut stream, hdr.req_id, WireErrCode::Internal, &e.to_string())?;
                    }
                }
            }
            OP_PUT_BLOB => {
                if cfg.read_only {
                    send_err(&mut stream, hdr.req_id, WireErrCode::ReadOnly, "server is read-only")?;
                    // Client may still stream chunks -> drop connection cleanly to avoid desync.
                    return Ok(());
                }
                if payload.len() != 40 {
                    send_err(&mut stream, hdr.req_id, WireErrCode::InvalidData, "expected 40B PUT_BLOB")?;
                    return Ok(());
                }
                let expected_id = Hash256(payload[0..32].try_into().unwrap());
                let total_len = u64::from_le_bytes(payload[32..40].try_into().unwrap());
                if total_len > MAX_BLOB_BYTES {
                    send_err(&mut stream, hdr.req_id, WireErrCode::TooLarge, "blob exceeds MAX_BLOB_BYTES")?;
                    return Ok(());
                }
                let prev = global_staging.fetch_add(total_len, Ordering::AcqRel);
                if prev.saturating_add(total_len) > cfg.max_global_staging_bytes {
                    global_staging.fetch_sub(total_len, Ordering::AcqRel);
                    send_err(&mut stream, hdr.req_id, WireErrCode::TooLarge, "staging budget exhausted")?;
                    return Ok(());
                }

                struct StageBudgetGuard {
                    ctr: Arc<AtomicU64>,
                    bytes: u64,
                }
                impl Drop for StageBudgetGuard {
                    fn drop(&mut self) {
                        self.ctr.fetch_sub(self.bytes, Ordering::AcqRel);
                    }
                }
                let _budget = StageBudgetGuard {
                    ctr: Arc::clone(&global_staging),
                    bytes: total_len,
                };

                let mut staging = cas.begin_blob_staging()?;
                let mut received = 0u64;
                let mut eof = (hdr.flags & FLAG_EOF) != 0;
                if total_len == 0 && !eof {
                    send_err(&mut stream, hdr.req_id, WireErrCode::InvalidData, "zero-byte PUT_BLOB must set FLAG_EOF")?;
                    return Ok(());
                }
                while !eof {
                    let (chdr, cdata) = read_frame(&mut stream, STREAM_CHUNK_BYTES)?;
                    if chdr.op != OP_PUT_CHUNK || chdr.req_id != hdr.req_id {
                        send_err(&mut stream, hdr.req_id, WireErrCode::InvalidData, "expected OP_PUT_CHUNK")?;
                        return Ok(());
                    }
                    received = received.saturating_add(cdata.len() as u64);
                    if received > total_len {
                        send_err(&mut stream, hdr.req_id, WireErrCode::InvalidData, "stream exceeded total_len")?;
                        return Ok(());
                    }
                    staging.write_all(&cdata)?;
                    eof = (chdr.flags & FLAG_EOF) != 0;
                }
                match cas.finish_blob_staging(staging, expected_id, total_len) {
                    Ok(()) => {
                        upload_leases.push(cas.pin_object_lease(ObjectKind::Blob, expected_id));
                        write_frame(&mut stream, OP_RESP_OK, FLAG_EOF, hdr.req_id, &[])?;
                        stream.flush()?;
                    }
                    Err(CasError::DigestMismatch { .. }) | Err(CasError::Format(_)) => {
                        send_err(&mut stream, hdr.req_id, WireErrCode::InvalidData, "blob digest/length mismatch")?;
                    }
                    Err(e) => {
                        send_err(&mut stream, hdr.req_id, WireErrCode::Internal, &e.to_string())?;
                    }
                }
            }
            OP_PIN_ROOT => {
                if cfg.read_only {
                    send_err(&mut stream, hdr.req_id, WireErrCode::ReadOnly, "server is read-only")?;
                    continue;
                }
                if payload.len() < 66 {
                    send_err(&mut stream, hdr.req_id, WireErrCode::InvalidData, "short PIN_ROOT")?;
                    continue;
                }
                let expected_old = Hash256(payload[0..32].try_into().unwrap());
                let new_root = Hash256(payload[32..64].try_into().unwrap());
                let name_len = u16::from_le_bytes(payload[64..66].try_into().unwrap()) as usize;
                if payload.len() != 66 + name_len {
                    send_err(&mut stream, hdr.req_id, WireErrCode::InvalidData, "malformed PIN_ROOT")?;
                    continue;
                }
                let Ok(name) = std::str::from_utf8(&payload[66..]) else {
                    send_err(&mut stream, hdr.req_id, WireErrCode::InvalidData, "non-UTF8 pin name")?;
                    continue;
                };
                match cas.pin_root_cas(&principal, name, expected_old, new_root) {
                    Ok(()) => {
                        write_frame(&mut stream, OP_RESP_OK, FLAG_EOF, hdr.req_id, &[])?;
                        stream.flush()?;
                    }
                    Err(CasError::InvalidRootName(r)) => {
                        send_err(&mut stream, hdr.req_id, WireErrCode::InvalidData, r)?;
                    }
                    Err(CasError::PinConflict) => {
                        send_err(&mut stream, hdr.req_id, WireErrCode::Conflict, "pin CAS conflict")?;
                    }
                    Err(CasError::MissingChild(_)) => {
                        send_err(&mut stream, hdr.req_id, WireErrCode::MissingChild, "root closure incomplete")?;
                    }
                    Err(e) => {
                        send_err(&mut stream, hdr.req_id, WireErrCode::Internal, &e.to_string())?;
                    }
                }
            }
            OP_GET_ROOT => {
                if payload.len() < 2 {
                    send_err(&mut stream, hdr.req_id, WireErrCode::InvalidData, "short GET_ROOT")?;
                    continue;
                }
                let name_len = u16::from_le_bytes(payload[0..2].try_into().unwrap()) as usize;
                if payload.len() != 2 + name_len {
                    send_err(&mut stream, hdr.req_id, WireErrCode::InvalidData, "malformed GET_ROOT")?;
                    continue;
                }
                let Ok(name) = std::str::from_utf8(&payload[2..]) else {
                    send_err(&mut stream, hdr.req_id, WireErrCode::InvalidData, "non-UTF8 pin name")?;
                    continue;
                };
                match cas.get_root(&principal, name) {
                    Ok(Some(root_id)) => {
                        write_frame(&mut stream, OP_RESP_OK, FLAG_EOF, hdr.req_id, root_id.as_bytes())?;
                        stream.flush()?;
                    }
                    Ok(None) => {
                        send_err(&mut stream, hdr.req_id, WireErrCode::NotFound, "root not found")?;
                    }
                    Err(CasError::InvalidRootName(r)) => {
                        send_err(&mut stream, hdr.req_id, WireErrCode::InvalidData, r)?;
                    }
                    Err(e) => {
                        send_err(&mut stream, hdr.req_id, WireErrCode::Internal, &e.to_string())?;
                    }
                }
            }
            OP_GET_INDEX => {
                if payload.len() != 32 {
                    send_err(&mut stream, hdr.req_id, WireErrCode::InvalidData, "expected 32B")?;
                    continue;
                }
                if let Some(delay) = cfg.inject_get_delay {
                    thread::sleep(delay);
                }
                let target_root = Hash256(payload[0..32].try_into().unwrap());
                match cas.open_local_trigram_index_file(target_root) {
                    Some((mut file, _index_id, total_len)) => {
                        if total_len > MAX_INDEX_BYTES {
                            send_err(
                                &mut stream,
                                hdr.req_id,
                                WireErrCode::TooLarge,
                                "index exceeds MAX_INDEX_BYTES",
                            )?;
                            continue;
                        }
                        let head_flags = if total_len == 0 { FLAG_EOF } else { 0 };
                        write_frame(
                            &mut stream,
                            OP_RESP_BLOB_HEAD,
                            head_flags,
                            hdr.req_id,
                            &total_len.to_le_bytes(),
                        )?;
                        if total_len > 0 {
                            let mut buf = vec![0u8; STREAM_CHUNK_BYTES];
                            let mut sent = 0u64;
                            while sent < total_len {
                                let want = ((total_len - sent) as usize).min(buf.len());
                                let n = file.read(&mut buf[..want])?;
                                if n == 0 {
                                    return Err(RpcError::Protocol(
                                        "unexpected EOF reading local trigram index",
                                    ));
                                }
                                sent += n as u64;
                                let cflags = if sent == total_len { FLAG_EOF } else { 0 };
                                write_frame(
                                    &mut stream,
                                    OP_RESP_CHUNK,
                                    cflags,
                                    hdr.req_id,
                                    &buf[..n],
                                )?;
                            }
                        }
                        stream.flush()?;
                    }
                    None => {
                        send_err(&mut stream, hdr.req_id, WireErrCode::NotFound, "index not found")?;
                    }
                }
            }
            _ => {
                send_err(&mut stream, hdr.req_id, WireErrCode::InvalidData, "unknown opcode")?;
                return Ok(());
            }
        }
    }

    Ok(())
}
