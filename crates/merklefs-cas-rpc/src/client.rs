//! Pooled CAS RPC client implementing `merklefs_cas::ObjectFetcher` and crash-safe
//! topological delta push (`push_tree_delta`).
//!
//! Strict framing safety: a connection is returned to the pool ONLY after its terminal
//! `FLAG_EOF` frame is completely consumed and `req_id` matches; any error, timeout,
//! or mismatch immediately closes and discards the connection (zero stream desync).

use std::collections::{HashSet, VecDeque};
use std::fs::File;
use std::io::{Read, Write};
use std::sync::atomic::{AtomicU32, AtomicU64, Ordering};
use std::sync::Arc;
use std::time::Duration;

use merklefs_cas::{CasError, CasStore, MetaKind, ObjectFetcher, ObjectKind, StagingWriter};
use merklefs_format::{EntryKind, Hash256, ENTRY_FLAG_CHUNKED, ENTRY_FLAG_INLINE};
use parking_lot::Mutex;

use crate::proto::*;
use crate::transport::{RpcEndpoint, RpcStream};

#[derive(Debug, Clone)]
pub struct ClientConfig {
    pub endpoint: RpcEndpoint,
    pub auth_token: Option<String>,
    pub max_idle_conns: usize,
    pub io_timeout: Duration,
}

impl ClientConfig {
    pub fn new(endpoint: RpcEndpoint) -> Self {
        Self {
            endpoint,
            auth_token: None,
            max_idle_conns: 16,
            io_timeout: Duration::from_secs(30),
        }
    }
}

#[derive(Debug, Clone, Default)]
pub struct PushStats {
    pub pruned_subtrees: usize,
    pub blobs_uploaded: usize,
    pub extents_uploaded: usize,
    pub shards_uploaded: usize,
    pub bytes_uploaded: u64,
}

pub struct CasRpcClient {
    cfg: ClientConfig,
    idle: Mutex<VecDeque<RpcStream>>,
    next_req_id: AtomicU64,
    /// Negotiated server capabilities from `OP_HELLO` (`u32::MAX` = not yet handshaked).
    server_caps: AtomicU32,
}

impl CasRpcClient {
    pub fn new(cfg: ClientConfig) -> Arc<Self> {
        Arc::new(Self {
            cfg,
            idle: Mutex::new(VecDeque::new()),
            next_req_id: AtomicU64::new(1),
            server_caps: AtomicU32::new(u32::MAX),
        })
    }

    /// Close all idle pooled connections (called during unmount/shutdown).
    pub fn cancel_all(&self) {
        let mut pool = self.idle.lock();
        while let Some(s) = pool.pop_front() {
            s.shutdown_both();
        }
    }

    fn checkout(&self) -> Result<RpcStream, RpcError> {
        if let Some(s) = self.idle.lock().pop_front() {
            return Ok(s);
        }
        self.open_authenticated()
    }

    fn return_clean(&self, s: RpcStream) {
        let mut pool = self.idle.lock();
        if pool.len() < self.cfg.max_idle_conns {
            pool.push_back(s);
        } else {
            s.shutdown_both();
        }
    }

    fn open_authenticated(&self) -> Result<RpcStream, RpcError> {
        let mut s = RpcStream::connect(&self.cfg.endpoint, self.cfg.io_timeout)?;
        let req_id = self.next_req_id.fetch_add(1, Ordering::Relaxed);
        let tok = self.cfg.auth_token.as_deref().unwrap_or("").as_bytes();
        let mut payload = Vec::with_capacity(2 + tok.len());
        payload.extend_from_slice(&(tok.len() as u16).to_le_bytes());
        payload.extend_from_slice(tok);
        write_frame(&mut s, OP_HELLO, FLAG_EOF, req_id, &payload)?;
        s.flush()?;
        let (rhdr, rpayload) = read_frame(&mut s, MAX_PREAUTH_FRAME)?;
        if rhdr.req_id != req_id {
            return Err(RpcError::Protocol("OP_HELLO req_id mismatch"));
        }
        if rhdr.op == OP_RESP_ERR {
            let (code, message) = decode_err_payload(&rpayload)?;
            return Err(RpcError::Remote { code, message });
        }
        if rhdr.op != OP_RESP_OK || (rhdr.flags & FLAG_EOF) == 0 {
            return Err(RpcError::Protocol("unexpected OP_HELLO reply"));
        }
        if rpayload.len() == 4 {
            let caps = u32::from_le_bytes(rpayload[0..4].try_into().unwrap());
            self.server_caps.store(caps, Ordering::Release);
        } else {
            self.server_caps.store(0, Ordering::Release);
        }
        Ok(s)
    }

    fn single_rpc(&self, op: u16, payload: &[u8], allow_retry: bool) -> Result<Vec<u8>, RpcError> {
        let mut attempt = 0;
        loop {
            attempt += 1;
            let mut s = self.checkout()?;
            let req_id = self.next_req_id.fetch_add(1, Ordering::Relaxed);
            let res = (|| -> Result<Vec<u8>, RpcError> {
                write_frame(&mut s, op, FLAG_EOF, req_id, payload)?;
                s.flush()?;
                let (rhdr, rpayload) = read_frame(&mut s, MAX_FRAME_PAYLOAD)?;
                if rhdr.req_id != req_id {
                    return Err(RpcError::Protocol("response req_id mismatch"));
                }
                if (rhdr.flags & FLAG_EOF) == 0 {
                    return Err(RpcError::Protocol("expected terminal FLAG_EOF"));
                }
                match rhdr.op {
                    OP_RESP_OK => Ok(rpayload),
                    OP_RESP_ERR => {
                        let (code, message) = decode_err_payload(&rpayload)?;
                        Err(RpcError::Remote { code, message })
                    }
                    _ => Err(RpcError::Protocol("unexpected response opcode")),
                }
            })();

            match res {
                Ok(data) => {
                    self.return_clean(s);
                    return Ok(data);
                }
                Err(RpcError::Remote { code, message }) => {
                    // Clean terminal error frame consumed -> connection is still in sync.
                    self.return_clean(s);
                    return Err(RpcError::Remote { code, message });
                }
                Err(e) => {
                    // Drop potentially half-read / desynced connection immediately!
                    s.shutdown_both();
                    if allow_retry && attempt == 1 && matches!(e, RpcError::Io(_)) {
                        continue;
                    }
                    return Err(e);
                }
            }
        }
    }

    pub fn has_objects(&self, items: &[(ObjectKind, Hash256)]) -> Result<Vec<bool>, RpcError> {
        let mut out = Vec::with_capacity(items.len());
        for chunk in items.chunks(MAX_HAS_BATCH) {
            let mut payload = Vec::with_capacity(4 + chunk.len() * 33);
            payload.extend_from_slice(&(chunk.len() as u32).to_le_bytes());
            for &(kind, id) in chunk {
                payload.push(object_kind_to_u8(kind));
                payload.extend_from_slice(id.as_bytes());
            }
            let bitset = self.single_rpc(OP_HAS_OBJECTS, &payload, true)?;
            if bitset.len() != chunk.len().div_ceil(8) {
                return Err(RpcError::Protocol("HAS bitset length mismatch"));
            }
            for i in 0..chunk.len() {
                out.push((bitset[i / 8] & (1u8 << (i % 8))) != 0);
            }
        }
        Ok(out)
    }

    pub fn put_meta(&self, kind: MetaKind, id: Hash256, bytes: &[u8]) -> Result<(), RpcError> {
        let mut payload = Vec::with_capacity(33 + bytes.len());
        payload.push(meta_kind_to_u8(kind));
        payload.extend_from_slice(id.as_bytes());
        payload.extend_from_slice(bytes);
        // Content-addressed immutable write is idempotent on retry.
        self.single_rpc(OP_PUT_META, &payload, true)?;
        Ok(())
    }

    pub fn put_blob_from_file(&self, id: Hash256, file: &File) -> Result<u64, RpcError> {
        let total_len = file.metadata()?.len();
        if total_len > MAX_BLOB_BYTES {
            return Err(RpcError::Remote {
                code: WireErrCode::TooLarge,
                message: "blob exceeds MAX_BLOB_BYTES".into(),
            });
        }

        let mut s = self.checkout()?;
        let req_id = self.next_req_id.fetch_add(1, Ordering::Relaxed);
        let res = (|| -> Result<(), RpcError> {
            let mut head = [0u8; 40];
            head[0..32].copy_from_slice(id.as_bytes());
            head[32..40].copy_from_slice(&total_len.to_le_bytes());
            let head_flags = if total_len == 0 { FLAG_EOF } else { 0 };
            write_frame(&mut s, OP_PUT_BLOB, head_flags, req_id, &head)?;

            if total_len > 0 {
                let mut reader = file.try_clone()?;
                use std::io::Seek;
                reader.seek(std::io::SeekFrom::Start(0))?;
                let mut buf = vec![0u8; STREAM_CHUNK_BYTES];
                let mut sent = 0u64;
                while sent < total_len {
                    let want = ((total_len - sent) as usize).min(buf.len());
                    let n = reader.read(&mut buf[..want])?;
                    if n == 0 {
                        return Err(RpcError::Protocol("unexpected EOF reading local blob"));
                    }
                    sent += n as u64;
                    let cflags = if sent == total_len { FLAG_EOF } else { 0 };
                    write_frame(&mut s, OP_PUT_CHUNK, cflags, req_id, &buf[..n])?;
                }
            }
            s.flush()?;
            let (rhdr, rpayload) = read_frame(&mut s, MAX_FRAME_PAYLOAD)?;
            if rhdr.req_id != req_id || (rhdr.flags & FLAG_EOF) == 0 {
                return Err(RpcError::Protocol("malformed PUT_BLOB reply"));
            }
            match rhdr.op {
                OP_RESP_OK => Ok(()),
                OP_RESP_ERR => {
                    let (code, message) = decode_err_payload(&rpayload)?;
                    Err(RpcError::Remote { code, message })
                }
                _ => Err(RpcError::Protocol("unexpected PUT_BLOB reply opcode")),
            }
        })();

        match res {
            Ok(()) => {
                self.return_clean(s);
                Ok(total_len)
            }
            Err(e) => {
                s.shutdown_both();
                Err(e)
            }
        }
    }

    pub fn pin_root_cas(
        &self,
        name: &str,
        expected_old: Hash256,
        new_root: Hash256,
    ) -> Result<(), RpcError> {
        let nb = name.as_bytes();
        let mut payload = Vec::with_capacity(66 + nb.len());
        payload.extend_from_slice(expected_old.as_bytes());
        payload.extend_from_slice(new_root.as_bytes());
        payload.extend_from_slice(&(nb.len() as u16).to_le_bytes());
        payload.extend_from_slice(nb);
        // CAS pin is idempotent on retry when same value.
        self.single_rpc(OP_PIN_ROOT, &payload, true)?;
        Ok(())
    }

    pub fn get_root(&self, name: &str) -> Result<Option<Hash256>, RpcError> {
        let nb = name.as_bytes();
        let mut payload = Vec::with_capacity(2 + nb.len());
        payload.extend_from_slice(&(nb.len() as u16).to_le_bytes());
        payload.extend_from_slice(nb);
        match self.single_rpc(OP_GET_ROOT, &payload, true) {
            Ok(bytes) => {
                if bytes.len() != 32 {
                    return Err(RpcError::Protocol("GET_ROOT reply must be 32B"));
                }
                Ok(Some(Hash256(bytes.try_into().unwrap())))
            }
            Err(RpcError::Remote {
                code: WireErrCode::NotFound,
                ..
            }) => Ok(None),
            Err(e) => Err(e),
        }
    }

    /// Push ONLY the missing delta closure under `root_shard_id` from `local_cas` to the remote
    /// CAS server in strict bottom-up topological order (Blobs -> Extents -> DirShards -> Pin).
    ///
    /// Uses local-only CAS reads (never fetches back from the server it is pushing to!).
    pub fn push_tree_delta(
        &self,
        local_cas: &CasStore,
        root_shard_id: Hash256,
        pin_name: Option<&str>,
    ) -> Result<PushStats, RpcError> {
        let mut stats = PushStats::default();
        let mut missing_blobs: Vec<Hash256> = Vec::new();
        let mut missing_extents: Vec<Hash256> = Vec::new();
        let mut missing_dirs_postorder: Vec<Hash256> = Vec::new();
        let mut visited_dirs: HashSet<Hash256> = HashSet::new();
        let mut seen_blobs: HashSet<Hash256> = HashSet::new();
        let mut seen_extents: HashSet<Hash256> = HashSet::new();

        // BFS/DFS discovery with server-verified completeness pruning via OP_HAS_OBJECTS.
        self.collect_missing_rec(
            local_cas,
            root_shard_id,
            &mut visited_dirs,
            &mut seen_extents,
            &mut seen_blobs,
            &mut missing_blobs,
            &mut missing_extents,
            &mut missing_dirs_postorder,
            &mut stats,
        )?;

        // Batch-check blobs & extents before uploading so shared unchanged blobs are skipped too.
        if !missing_blobs.is_empty() {
            let query: Vec<(ObjectKind, Hash256)> = missing_blobs
                .iter()
                .map(|&id| (ObjectKind::Blob, id))
                .collect();
            let present = self.has_objects(&query)?;
            for (id, has) in missing_blobs.into_iter().zip(present) {
                if has {
                    continue;
                }
                let cas_fd = local_cas
                    .try_open_local_blob(id)
                    .ok_or(CasError::NotFound(id))?;
                let bytes = self.put_blob_from_file(id, cas_fd.file())?;
                stats.blobs_uploaded += 1;
                stats.bytes_uploaded += bytes;
            }
        }

        if !missing_extents.is_empty() {
            let query: Vec<(ObjectKind, Hash256)> = missing_extents
                .iter()
                .map(|&id| (ObjectKind::ExtentShard, id))
                .collect();
            let present = self.has_objects(&query)?;
            for (id, has) in missing_extents.into_iter().zip(present) {
                if has {
                    continue;
                }
                let path = local_cas.object_path(ObjectKind::ExtentShard, id);
                let raw = std::fs::read(&path)?;
                self.put_meta(MetaKind::ExtentShard, id, &raw)?;
                stats.extents_uploaded += 1;
                stats.bytes_uploaded += raw.len() as u64;
            }
        }

        // Upload DirShards strictly bottom-up (children before parents).
        for sid in missing_dirs_postorder {
            let shard = local_cas
                .try_get_local_dir_shard(sid)
                .ok_or(CasError::NotFound(sid))?;
            self.put_meta(MetaKind::DirShard, sid, shard.as_bytes())?;
            stats.shards_uploaded += 1;
            stats.bytes_uploaded += shard.byte_len() as u64;
        }

        if let Some(name) = pin_name {
            let existing = self.get_root(name)?.unwrap_or(Hash256::ZERO);
            self.pin_root_cas(name, existing, root_shard_id)?;
        }

        Ok(stats)
    }

    #[allow(clippy::too_many_arguments)]
    fn collect_missing_rec(
        &self,
        local_cas: &CasStore,
        shard_id: Hash256,
        visited_dirs: &mut HashSet<Hash256>,
        seen_extents: &mut HashSet<Hash256>,
        seen_blobs: &mut HashSet<Hash256>,
        missing_blobs: &mut Vec<Hash256>,
        missing_extents: &mut Vec<Hash256>,
        missing_dirs_postorder: &mut Vec<Hash256>,
        stats: &mut PushStats,
    ) -> Result<(), RpcError> {
        if !visited_dirs.insert(shard_id) {
            return Ok(());
        }
        // Server answers `true` ONLY if `shard_id`'s entire transitive closure is complete!
        let has = self.has_objects(&[(ObjectKind::DirShard, shard_id)])?[0];
        if has {
            stats.pruned_subtrees += 1;
            return Ok(());
        }

        let shard = local_cas
            .try_get_local_dir_shard(shard_id)
            .ok_or(CasError::NotFound(shard_id))?;

        let mut child_dirs: Vec<Hash256> = Vec::new();
        for e in shard.iter() {
            match e.kind {
                EntryKind::RadixChild | EntryKind::Dir => {
                    child_dirs.push(e.target_id);
                }
                EntryKind::File => {
                    if (e.flags & ENTRY_FLAG_INLINE) != 0 {
                        continue;
                    }
                    if (e.flags & ENTRY_FLAG_CHUNKED) != 0 {
                        if seen_extents.insert(e.target_id) {
                            let ext = local_cas
                                .try_get_local_extent_shard(e.target_id, Some(e.size))
                                .ok_or(CasError::NotFound(e.target_id))?;
                            for i in 0..ext.chunk_count() {
                                let cid = ext.chunk_id(i);
                                if !cid.is_zero() && seen_blobs.insert(cid) {
                                    missing_blobs.push(cid);
                                }
                            }
                            missing_extents.push(e.target_id);
                        }
                    } else if seen_blobs.insert(e.target_id) {
                        missing_blobs.push(e.target_id);
                    }
                }
                EntryKind::Symlink => {}
            }
        }

        // Batch-prune all child subtrees in 1 RTT!
        if !child_dirs.is_empty() {
            let query: Vec<(ObjectKind, Hash256)> = child_dirs
                .iter()
                .map(|&id| (ObjectKind::DirShard, id))
                .collect();
            let present = self.has_objects(&query)?;
            for (cid, is_complete) in child_dirs.into_iter().zip(present) {
                if is_complete {
                    stats.pruned_subtrees += 1;
                    visited_dirs.insert(cid);
                } else {
                    self.collect_missing_rec(
                        local_cas,
                        cid,
                        visited_dirs,
                        seen_extents,
                        seen_blobs,
                        missing_blobs,
                        missing_extents,
                        missing_dirs_postorder,
                        stats,
                    )?;
                }
            }
        }

        missing_dirs_postorder.push(shard_id);
        Ok(())
    }
}

impl ObjectFetcher for CasRpcClient {
    fn fetch_metadata(&self, kind: MetaKind, id: Hash256) -> Result<Vec<u8>, CasError> {
        let mut payload = [0u8; 33];
        payload[0] = meta_kind_to_u8(kind);
        payload[1..33].copy_from_slice(id.as_bytes());
        self.single_rpc(OP_GET_META, &payload, true)
            .map_err(|e| e.into_cas_error(Some(id)))
    }

    fn fetch_payload(&self, id: Hash256, staging: &mut StagingWriter) -> Result<(), CasError> {
        let mut s = self.checkout().map_err(|e| e.into_cas_error(Some(id)))?;
        let req_id = self.next_req_id.fetch_add(1, Ordering::Relaxed);
        let res = (|| -> Result<(), RpcError> {
            write_frame(&mut s, OP_GET_BLOB, FLAG_EOF, req_id, id.as_bytes())?;
            s.flush()?;
            let (hhdr, hpayload) = read_frame(&mut s, MAX_FRAME_PAYLOAD)?;
            if hhdr.req_id != req_id {
                return Err(RpcError::Protocol("GET_BLOB head req_id mismatch"));
            }
            if hhdr.op == OP_RESP_ERR {
                let (code, message) = decode_err_payload(&hpayload)?;
                return Err(RpcError::Remote { code, message });
            }
            if hhdr.op != OP_RESP_BLOB_HEAD || hpayload.len() != 8 {
                return Err(RpcError::Protocol("expected OP_RESP_BLOB_HEAD"));
            }
            let total_len = u64::from_le_bytes(hpayload[0..8].try_into().unwrap());
            if total_len > MAX_BLOB_BYTES {
                return Err(RpcError::Protocol("remote blob exceeds MAX_BLOB_BYTES"));
            }
            let mut eof = (hhdr.flags & FLAG_EOF) != 0;
            if total_len == 0 {
                if !eof {
                    return Err(RpcError::Protocol("zero-byte blob head missing FLAG_EOF"));
                }
                return Ok(());
            }
            let mut received = 0u64;
            while !eof {
                let (chdr, cdata) = read_frame(&mut s, STREAM_CHUNK_BYTES)?;
                if chdr.op != OP_RESP_CHUNK || chdr.req_id != req_id {
                    return Err(RpcError::Protocol("expected OP_RESP_CHUNK"));
                }
                received = received.saturating_add(cdata.len() as u64);
                if received > total_len {
                    return Err(RpcError::Protocol("remote blob stream exceeded total_len"));
                }
                staging.write_all(&cdata)?;
                eof = (chdr.flags & FLAG_EOF) != 0;
            }
            if received != total_len {
                return Err(RpcError::Protocol("remote blob stream truncated"));
            }
            Ok(())
        })();

        match res {
            Ok(()) => {
                self.return_clean(s);
                Ok(())
            }
            Err(RpcError::Remote { code, message }) => {
                self.return_clean(s);
                Err(RpcError::Remote { code, message }.into_cas_error(Some(id)))
            }
            Err(e) => {
                s.shutdown_both();
                Err(e.into_cas_error(Some(id)))
            }
        }
    }

    fn fetch_trigram_index(&self, target_shard_id: Hash256) -> Result<Vec<u8>, CasError> {
        let mut s = self
            .checkout()
            .map_err(|e| e.into_cas_error(Some(target_shard_id)))?;
        let caps = self.server_caps.load(Ordering::Acquire);
        if caps != u32::MAX && (caps & SERVER_CAP_TRIGRAM_INDEX) == 0 {
            self.return_clean(s);
            return Err(CasError::NotFound(target_shard_id));
        }

        let req_id = self.next_req_id.fetch_add(1, Ordering::Relaxed);
        let res = (|| -> Result<Vec<u8>, RpcError> {
            write_frame(
                &mut s,
                OP_GET_INDEX,
                FLAG_EOF,
                req_id,
                target_shard_id.as_bytes(),
            )?;
            s.flush()?;
            let (hhdr, hpayload) = read_frame(&mut s, MAX_FRAME_PAYLOAD)?;
            if hhdr.req_id != req_id {
                return Err(RpcError::Protocol("GET_INDEX head req_id mismatch"));
            }
            if hhdr.op == OP_RESP_ERR {
                let (code, message) = decode_err_payload(&hpayload)?;
                return Err(RpcError::Remote { code, message });
            }
            if hhdr.op != OP_RESP_BLOB_HEAD || hpayload.len() != 8 {
                return Err(RpcError::Protocol("expected OP_RESP_BLOB_HEAD for GET_INDEX"));
            }
            let total_len = u64::from_le_bytes(hpayload[0..8].try_into().unwrap());
            if total_len > MAX_INDEX_BYTES {
                return Err(RpcError::Protocol("remote index exceeds MAX_INDEX_BYTES"));
            }
            let mut eof = (hhdr.flags & FLAG_EOF) != 0;
            if total_len == 0 {
                if !eof {
                    return Err(RpcError::Protocol("zero-byte index head missing FLAG_EOF"));
                }
                return Ok(Vec::new());
            }
            let mut out = Vec::with_capacity(total_len as usize);
            while !eof {
                let (chdr, cdata) = read_frame(&mut s, STREAM_CHUNK_BYTES)?;
                if chdr.op != OP_RESP_CHUNK || chdr.req_id != req_id {
                    return Err(RpcError::Protocol("expected OP_RESP_CHUNK for GET_INDEX"));
                }
                if (out.len() as u64).saturating_add(cdata.len() as u64) > total_len {
                    return Err(RpcError::Protocol("remote index stream exceeded total_len"));
                }
                out.extend_from_slice(&cdata);
                eof = (chdr.flags & FLAG_EOF) != 0;
            }
            if out.len() as u64 != total_len {
                return Err(RpcError::Protocol("remote index stream truncated"));
            }
            Ok(out)
        })();

        match res {
            Ok(bytes) => {
                self.return_clean(s);
                Ok(bytes)
            }
            Err(RpcError::Remote { code, message }) => {
                self.return_clean(s);
                Err(RpcError::Remote { code, message }.into_cas_error(Some(target_shard_id)))
            }
            Err(e) => {
                s.shutdown_both();
                Err(e.into_cas_error(Some(target_shard_id)))
            }
        }
    }
}
