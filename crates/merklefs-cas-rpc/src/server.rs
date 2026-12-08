//! Trusted host / regional CAS RPC server (`CasRpcServer`).
//!
//! Security & integrity invariants:
//! - Strictly content-addressed: never parses guest paths or symlinks.
//! - Mandatory `OP_HELLO` handshake with 5s deadline & 4 KiB pre-auth frame cap.
//! - Principal-scoped compare-and-swap root pins (`roots/<principal>/<name>.root`).
//! - Server-side closure enforcement on `OP_PUT_META` (`MissingChild` on incomplete subtree).
//! - Active per-connection GC pin leases (`GcPinGuard`) + global staging byte cap.

use std::collections::HashMap;
use std::io::{self, Read, Write};
use std::net::SocketAddr;
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};
use std::sync::Arc;
use std::thread;
use std::time::{Duration, Instant};

use merklefs_cas::{validate_root_name, CasError, CasStore, GcPinGuard, MetaKind, ObjectKind};
use merklefs_format::{Domain, DomainHasher, Hash256};

use crate::proto::*;
use crate::transport::{PeerIdentity, RpcEndpoint, RpcListener, RpcStream};

#[derive(Debug, Clone)]
pub struct ServerConfig {
    pub endpoint: RpcEndpoint,
    pub read_only: bool,
    /// Legacy single bearer token (maps to a deterministic token-derived principal on TCP).
    pub auth_token: Option<String>,
    /// Per-token principal mapping (`token -> principal_name`) for tenant-isolated root pins.
    pub token_principals: HashMap<String, String>,
    /// Explicit opt-in to allow unauthenticated loopback TCP connections (default: `false`).
    pub allow_unauthenticated_tcp_loopback: bool,
    /// Allowed guest CIDs when binding `AF_VSOCK` (empty = deny all vsock peers!).
    pub allowed_vsock_cids: Vec<u32>,
    pub max_conns: usize,
    pub max_global_staging_bytes: u64,
    pub io_timeout: Duration,
    /// Total monotonic deadline for completing the pre-auth `OP_HELLO` handshake.
    pub preauth_timeout: Duration,
    /// Optional artificial latency injected on `GET_*` for async fault-isolation testing.
    pub inject_get_delay: Option<Duration>,
}

impl ServerConfig {
    pub fn new(endpoint: RpcEndpoint) -> Self {
        Self {
            endpoint,
            read_only: false,
            auth_token: None,
            token_principals: HashMap::new(),
            allow_unauthenticated_tcp_loopback: false,
            allowed_vsock_cids: Vec::new(),
            max_conns: 256,
            max_global_staging_bytes: 256 * 1024 * 1024,
            io_timeout: Duration::from_secs(30),
            preauth_timeout: Duration::from_secs(5),
            inject_get_delay: None,
        }
    }

    pub fn has_auth_tokens(&self) -> bool {
        self.auth_token.is_some() || !self.token_principals.is_empty()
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

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum AcceptErrAction {
    /// No pending connection (`WouldBlock`/`EAGAIN`) — short poll sleep.
    PollSleep,
    /// Immediate retry (`EINTR`, `ECONNRESET`, `ECONNABORTED`).
    Continue,
    /// Resource exhaustion (`EMFILE`, `ENFILE`, `ENOBUFS`, `ENOMEM`) or unexpected transient error — backoff and keep listening.
    Backoff,
    /// Listener fd itself is closed/invalid (`EBADF`, `ENOTSOCK`) — terminate accept loop.
    Fatal,
}

fn classify_accept_error(err: &io::Error) -> AcceptErrAction {
    if err.kind() == io::ErrorKind::WouldBlock {
        return AcceptErrAction::PollSleep;
    }
    match err.raw_os_error() {
        Some(libc::EBADF) | Some(libc::ENOTSOCK) => AcceptErrAction::Fatal,
        Some(libc::EINTR) | Some(libc::ECONNRESET) | Some(libc::ECONNABORTED) => {
            AcceptErrAction::Continue
        }
        Some(libc::EMFILE) | Some(libc::ENFILE) | Some(libc::ENOBUFS) | Some(libc::ENOMEM) => {
            AcceptErrAction::Backoff
        }
        _ => match err.kind() {
            io::ErrorKind::Interrupted
            | io::ErrorKind::ConnectionReset
            | io::ErrorKind::ConnectionAborted => AcceptErrAction::Continue,
            _ => AcceptErrAction::Backoff,
        },
    }
}

fn validate_server_config(cfg: &ServerConfig) -> io::Result<()> {
    if cfg.auth_token.as_deref() == Some("") {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            "auth_token must not be empty",
        ));
    }
    for (tok, principal) in &cfg.token_principals {
        if tok.is_empty() {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "token_principals keys must not be empty",
            ));
        }
        validate_root_name(principal).map_err(|e| {
            io::Error::new(
                io::ErrorKind::InvalidInput,
                format!("invalid principal name '{principal}': {e}"),
            )
        })?;
    }
    if matches!(cfg.endpoint, RpcEndpoint::Tcp(_))
        && !cfg.has_auth_tokens()
        && !cfg.allow_unauthenticated_tcp_loopback
    {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            "TCP listener requires auth_token or token_principals (or explicit allow_unauthenticated_tcp_loopback)",
        ));
    }
    Ok(())
}

pub struct CasRpcServer;

impl CasRpcServer {
    pub fn start(cfg: ServerConfig, cas: Arc<CasStore>) -> io::Result<CasRpcServerHandle> {
        validate_server_config(&cfg)?;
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
                            if let Err(e) = thread::Builder::new()
                                .name("merklefs-casd-conn".into())
                                .spawn(move || {
                                    let _ = handle_conn(
                                        stream, peer, cas_c, cfg_c, stop_c, stage_c,
                                    );
                                    conns_c.fetch_sub(1, Ordering::AcqRel);
                                })
                            {
                                active_conns.fetch_sub(1, Ordering::AcqRel);
                                eprintln!("merklefs-casd: failed to spawn connection worker: {e}");
                            }
                        }
                        Err(e) => match classify_accept_error(&e) {
                            AcceptErrAction::PollSleep => {
                                thread::sleep(Duration::from_millis(5));
                            }
                            AcceptErrAction::Continue => continue,
                            AcceptErrAction::Backoff => {
                                eprintln!("merklefs-casd: transient accept error ({e}), backing off");
                                thread::sleep(Duration::from_millis(50));
                            }
                            AcceptErrAction::Fatal => {
                                eprintln!("merklefs-casd: fatal listener error ({e}), stopping accept loop");
                                break;
                            }
                        },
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

fn derive_token_principal(token: &[u8]) -> String {
    let mut hasher = DomainHasher::new(Domain::Blob);
    hasher.update(b"merklefs-cas-rpc-principal-v1:");
    hasher.update(token);
    let hex = hasher.finalize().to_hex();
    format!("tok-{}", &hex[..16])
}

/// Constant-time lookup across all configured tokens without short-circuiting early.
fn match_configured_token(presented: &[u8], cfg: &ServerConfig) -> Option<String> {
    let mut matched: Option<String> = None;
    for (tok, principal) in &cfg.token_principals {
        if constant_time_eq(presented, tok.as_bytes()) {
            matched = Some(principal.clone());
        }
    }
    if let Some(ref single) = cfg.auth_token {
        if constant_time_eq(presented, single.as_bytes()) && matched.is_none() {
            matched = Some(derive_token_principal(single.as_bytes()));
        }
    }
    matched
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
            if cfg.has_auth_tokens() {
                let Some(tok_principal) = match_configured_token(token, cfg) else {
                    return Err("invalid auth token");
                };
                if !cfg.token_principals.is_empty() {
                    return Ok(tok_principal);
                }
            }
            Ok(peer.principal_name())
        }
        PeerIdentity::VsockCid(cid) => {
            if !cfg.allowed_vsock_cids.contains(cid) {
                return Err("vsock cid not in allowlist");
            }
            if cfg.has_auth_tokens() {
                let Some(tok_principal) = match_configured_token(token, cfg) else {
                    return Err("invalid auth token");
                };
                if !cfg.token_principals.is_empty() {
                    return Ok(tok_principal);
                }
            }
            Ok(peer.principal_name())
        }
        PeerIdentity::TcpAddr(_) => {
            if cfg.has_auth_tokens() {
                match_configured_token(token, cfg).ok_or("invalid auth token")
            } else if cfg.allow_unauthenticated_tcp_loopback && peer.is_loopback_tcp() {
                Ok("tcp-local".to_string())
            } else {
                Err("TCP authentication required")
            }
        }
    }
}

fn read_exact_until(
    stream: &mut RpcStream,
    mut buf: &mut [u8],
    deadline: Instant,
) -> io::Result<()> {
    while !buf.is_empty() {
        let now = Instant::now();
        if now >= deadline {
            return Err(io::Error::new(
                io::ErrorKind::TimedOut,
                "pre-auth handshake deadline exceeded",
            ));
        }
        let remaining = deadline.saturating_duration_since(now);
        stream.set_read_timeout(remaining.max(Duration::from_millis(1)))?;
        match stream.read(buf) {
            Ok(0) => {
                return Err(io::Error::new(
                    io::ErrorKind::UnexpectedEof,
                    "EOF before pre-auth handshake completed",
                ));
            }
            Ok(n) => {
                buf = &mut buf[n..];
            }
            Err(e) if e.kind() == io::ErrorKind::Interrupted => continue,
            Err(e)
                if e.kind() == io::ErrorKind::WouldBlock
                    || e.kind() == io::ErrorKind::TimedOut =>
            {
                if Instant::now() >= deadline {
                    return Err(io::Error::new(
                        io::ErrorKind::TimedOut,
                        "pre-auth handshake deadline exceeded",
                    ));
                }
            }
            Err(e) => return Err(e),
        }
    }
    Ok(())
}

fn read_frame_before_deadline(
    stream: &mut RpcStream,
    max_payload: usize,
    deadline: Instant,
) -> Result<(FrameHeader, Vec<u8>), RpcError> {
    let mut hdr_buf = [0u8; FRAME_HEADER_LEN];
    read_exact_until(stream, &mut hdr_buf, deadline)?;
    let hdr = FrameHeader::decode(&hdr_buf, max_payload)?;
    let mut payload = vec![0u8; hdr.payload_len as usize];
    if !payload.is_empty() {
        read_exact_until(stream, &mut payload, deadline)?;
    }
    Ok((hdr, payload))
}

fn handle_conn(
    mut stream: RpcStream,
    peer: PeerIdentity,
    cas: Arc<CasStore>,
    cfg: Arc<ServerConfig>,
    stop: Arc<AtomicBool>,
    global_staging: Arc<AtomicU64>,
) -> Result<(), RpcError> {
    // 1. Mandatory OP_HELLO handshake bounded by a total monotonic deadline & 4 KiB cap.
    let preauth_timeout = cfg.preauth_timeout.max(Duration::from_millis(1));
    let preauth_deadline = Instant::now() + preauth_timeout;
    stream.set_timeouts(preauth_timeout)?;
    let (hello_hdr, hello_payload) =
        read_frame_before_deadline(&mut stream, MAX_PREAUTH_FRAME, preauth_deadline)?;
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

#[cfg(test)]
mod tests {
    use super::*;
    use std::net::{IpAddr, Ipv4Addr};

    #[test]
    fn accept_error_classification_keeps_loop_alive_on_transient_errors() {
        for raw in [libc::EMFILE, libc::ENFILE, libc::ENOBUFS, libc::ENOMEM] {
            let err = io::Error::from_raw_os_error(raw);
            assert_eq!(classify_accept_error(&err), AcceptErrAction::Backoff);
        }
        for raw in [libc::EINTR, libc::ECONNRESET, libc::ECONNABORTED] {
            let err = io::Error::from_raw_os_error(raw);
            assert_eq!(classify_accept_error(&err), AcceptErrAction::Continue);
        }
        assert_eq!(
            classify_accept_error(&io::Error::from(io::ErrorKind::WouldBlock)),
            AcceptErrAction::PollSleep
        );
        for raw in [libc::EBADF, libc::ENOTSOCK] {
            let err = io::Error::from_raw_os_error(raw);
            assert_eq!(classify_accept_error(&err), AcceptErrAction::Fatal);
        }
    }

    #[test]
    fn authorize_peer_tcp_requires_auth_and_isolates_token_principals() {
        let loopback = PeerIdentity::TcpAddr(SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), 12345));
        let remote = PeerIdentity::TcpAddr(SocketAddr::new(IpAddr::V4(Ipv4Addr::new(10, 0, 0, 2)), 12345));

        // Default config denies even loopback TCP without auth.
        let default_cfg = ServerConfig::new(RpcEndpoint::Tcp("127.0.0.1:0".into()));
        assert!(authorize_peer(&loopback, b"", &default_cfg).is_err());
        assert!(authorize_peer(&remote, b"", &default_cfg).is_err());

        // Explicit opt-in allows loopback only, still denying remote TCP.
        let mut opt_in_cfg = default_cfg.clone();
        opt_in_cfg.allow_unauthenticated_tcp_loopback = true;
        assert_eq!(authorize_peer(&loopback, b"", &opt_in_cfg).unwrap(), "tcp-local");
        assert!(authorize_peer(&remote, b"", &opt_in_cfg).is_err());

        // Multi-token config maps each token to its configured principal on both loopback and remote TCP.
        let mut multi_cfg = default_cfg;
        multi_cfg.token_principals.insert("tok-a".into(), "tenant-a".into());
        multi_cfg.token_principals.insert("tok-b".into(), "tenant-b".into());
        assert_eq!(authorize_peer(&remote, b"tok-a", &multi_cfg).unwrap(), "tenant-a");
        assert_eq!(authorize_peer(&remote, b"tok-b", &multi_cfg).unwrap(), "tenant-b");
        assert!(authorize_peer(&loopback, b"", &multi_cfg).is_err());
    }
}

