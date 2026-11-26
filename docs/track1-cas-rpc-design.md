# Track 1 Design Doc: Transport-Agnostic CAS RPC, Off-Ring Async Faulting & `--rw` W3 Fast Path

**Status:** Draft / Review Spec  
**Date:** 2026-11-26  
**Parent Docs:** [Architecture & Design](design.md), [Unified Sandbox Storage Stack](sandbox-storage-stack.md), [Phase 1 Design](phase1-design.md)

---

## 1. Goals & Scope

Track 1 upgrades `merklefs` from a single-host local-only daemon into a **multi-sandbox, VM-ready, remote-backed virtual filesystem** while closing the two remaining Phase 1 performance/readiness gaps identified in `docs/phase1-results.md`:

1. **`crates/merklefs-cas-rpc` (Transport-Agnostic CAS RPC Client & Server):**
   - Implements the narrow host↔guest trust boundary from `docs/sandbox-storage-stack.md` §5: the host CAS daemon (`merklefs-casd`) exposes **only content-addressed immutable object RPCs** (`GET_META`, `GET_BLOB`, `HAS_OBJECTS`, `PUT_META`, `PUT_BLOB`, `PIN_ROOT`, `GET_ROOT`)—never parsing guest paths or symlinks.
   - Runs identically over **Unix domain sockets** (container/dev), **TCP** (cross-host / regional cache), and **Linux `AF_VSOCK` (`virtio-vsock`)** (Firecracker / Kata microVMs) behind a single `TransportConnector` trait.
   - Integrates cleanly with `merklefs-cas::ObjectFetcher` (lazy pull) and adds `SnapshotPusher` (topological delta upload on `SNAPSHOT --push`).
2. **Off-Ring Async Fault Worker Pool in `merklefs-fuse`:**
   - Prevents slow remote `ObjectFetcher` misses from stalling `libfuse`'s per-CPU `io_uring` worker threads, while keeping local cache hits zero-hop inline on the ring thread.
3. **Per-Inode `attr_timeout` on `--rw` Mounts:**
   - Recovers `--rw` W3 small-file throughput (Phase 1 measured `69.1k` on `--rw` vs `118.8k` on `--ro` for 8 KiB, and `102.6k` vs `172.9k` for 2 KiB) by caching immutable `BaseFile`/`BaseDir` attributes (`attr_timeout = 60s`) while keeping `DirtyScratch`/modified inodes at `attr_timeout = 0s` and explicitly invalidating on CoW.

### Non-Goals
- Multi-host distributed POSIX locking or concurrent shared writes to the same mutable mount.
- Full TLS/mTLS PKI management (Phase 1.5 focuses on local Unix socket `SO_PEERCRED`, `virtio-vsock` VM-CID isolation, and optional bearer-token authentication for TCP).
- `merklefs-git` or OCI image adapters (separate track).

---

## 2. Architecture Overview

```mermaid
flowchart LR
    subgraph SandboxA["Sandbox A (Container or Firecracker microVM)"]
        A_APP["Agent Process"] --> A_FUSE["merklefs-fuse (io_uring + selective passthrough + AsyncFaultPool)"]
        A_FUSE --> A_FS["merklefs-fs (CoW Delta Map + SNAPSHOT)"]
        A_FS --> A_CAS["Local Cold/Warm CasStore (NVMe)"]
        A_CAS -->|"miss / push"| A_RPC["CasRpcClient (Unix / TCP / vsock)"]
    end

    subgraph HostCAS["Trusted Host / Regional CAS Daemon (merklefs-casd)"]
        SRV["CasRpcServer (content-addressed ONLY, zero path parsing)"]
        HCAS["Host Shared CasStore (BLAKE3 verified, singleflight, pins)"]
        SRV --> HCAS
    end

    subgraph SandboxB["Sandbox B (Cold Local CAS)"]
        B_RPC["CasRpcClient"] --> B_CAS["Local CasStore (starts empty)"]
        B_CAS --> B_FS["merklefs-fs (CLONE new_root_shard_id)"]
    end

    A_RPC <-->|"framed binary streaming RPC"| SRV
    B_RPC <-->|"lazy fault only touched shards/blobs"| SRV
```

---

## 3. Binary Framed Streaming Wire Protocol (`merklefs-cas-rpc`)

### 3.1 Framing, Explicit Opcodes & Limits
All RPC messages use explicit little-endian 24-byte frame headers over any byte-stream transport (`UnixStream`, `TcpStream`, or `AF_VSOCK` `SOCK_STREAM`):

| Offset | Type | Field | Description |
|---:|---|---|---|
| `0` | `[u8; 4]` | `magic` | `b"MKR1"` |
| `4` | `u16` | `version` | `1` |
| `6` | `u16` | `op` | Request, stream, or response opcode (explicit table below) |
| `8` | `u32` | `flags` | Bit 0: `FLAG_EOF` (terminal frame); all other bits must be `0` |
| `12` | `u64` | `req_id` | Client-chosen correlation ID echoed verbatim in every response frame |
| `20` | `u32` | `payload_len` | Exact byte length of payload following header (`<= MAX_FRAME_PAYLOAD`) |

**Hard server & client DoS / resource limits:**
- `MAX_PREAUTH_FRAME = 4 * 1024` (4 KiB cap before `OP_HELLO` succeeds; `5s` handshake deadline)
- `MAX_FRAME_PAYLOAD = 4 * 1024 * 1024 + 64` (fits any `DirShard <= 256 KiB` or `ExtentShard <= 4 MiB`)
- `STREAM_CHUNK_BYTES = 64 * 1024` (64 KiB streaming frames — constant memory on both client and server)
- `MAX_BLOB_BYTES = 64 * 1024 * 1024` (enforced by BOTH server on `PUT_BLOB` and client on `GET_BLOB` before finishing `StagingWriter`!)
- `MAX_HAS_BATCH = 4_096` (validated before allocation; payload length MUST equal `4 + count * 33`)
- `MAX_CONCURRENT_CONNS = 256`, `MAX_GLOBAL_STAGING_BYTES = 256 MiB`, per-frame progress timeout `30s`

### 3.2 Explicit Numeric Opcodes & Terminal-Frame Grammar

| Opcode | Value | Request / Stream Payload | Response Frames |
|---|---:|---|---|
| `OP_HELLO` | `0x0001` | `[u16 token_len][token bytes]` (MANDATORY first frame!) | `OP_RESP_OK` (`[u32 server_caps]`: bit 0 = writable) or `OP_RESP_ERR(PermissionDenied)` |
| `OP_GET_META` | `0x0002` | Exact 33 B: `[u8 meta_kind (1=Dir, 2=Extent)][Hash256]` | `OP_RESP_OK` (`FLAG_EOF`, raw bytes) or `OP_RESP_ERR(NotFound)` |
| `OP_GET_BLOB` | `0x0003` | Exact 32 B: `[Hash256]` | `OP_RESP_BLOB_HEAD` (`[u64 total_len]`; sets `FLAG_EOF` directly if `total_len == 0`!), followed by `OP_RESP_CHUNK` frames whose lengths sum to exactly `total_len` (final sets `FLAG_EOF`), or `OP_RESP_ERR(NotFound)` |
| `OP_HAS_OBJECTS` | `0x0004` | Exact `4 + 33*count` B: `[u32 count]` + `count * ([u8 obj_kind][Hash256])` | `OP_RESP_OK` (`FLAG_EOF`, packed bitset of exact `ceil(count/8)` bytes; bit `i` = 1 iff object `i` is **complete** and published) |
| `OP_PUT_META` | `0x0005` | `[u8 meta_kind][Hash256 expected_id][raw bytes]` | Server validates format + BLAKE3 + **verifies all direct child objects already exist (closure invariant!)**, publishes via `RENAME_NOREPLACE`, marks complete, replies `OP_RESP_OK` (or `OP_RESP_ERR(MissingChild)`) |
| `OP_PUT_BLOB` | `0x0006` | Exact 40 B: `[Hash256 expected_id][u64 total_len]` (`FLAG_EOF` if `total_len == 0`) | Followed by `OP_PUT_CHUNK` (`0x0007`) frames summing to `total_len` (final sets `FLAG_EOF`). Server streams into `StagingWriter`, verifies `len == total_len` and BLAKE3 == `expected_id`, publishes via `RENAME_NOREPLACE`, replies `OP_RESP_OK` |
| `OP_PUT_CHUNK` | `0x0007` | `[chunk bytes <= 64 KiB]` (`FLAG_EOF` on final chunk) | Terminal reply `OP_RESP_OK` / `OP_RESP_ERR` after final chunk |
| `OP_PIN_ROOT` | `0x0008` | `[Hash256 expected_old (ZERO=create)][Hash256 new_root][u16 name_len][name]` | **Compare-and-swap** within authenticated principal's namespace (`roots/<principal>/<name>.root` via `openat + O_NOFOLLOW`), verifies `new_root` is **complete**, replies `OP_RESP_OK` (idempotent if current == `new_root`, `Conflict` on mismatch) |
| `OP_GET_ROOT` | `0x0009` | `[u16 name_len][name]` | `OP_RESP_OK` (`[Hash256]`) from caller's principal namespace, or `OP_RESP_ERR(NotFound)` |
| `OP_RESP_OK` | `0x8001` | — | Terminal success frame (`FLAG_EOF`) |
| `OP_RESP_ERR` | `0x8002` | — | Terminal error frame (`FLAG_EOF`): `[u32 err_code][u16 msg_len][utf8 msg]` |
| `OP_RESP_BLOB_HEAD` | `0x8003` | — | Stream header: `[u64 total_len]` (`FLAG_EOF` iff `total_len == 0`) |
| `OP_RESP_CHUNK` | `0x8004` | — | Stream data chunk (`FLAG_EOF` on last chunk) |

**Wire Error Codes (`OP_RESP_ERR`):** `1=NotFound`, `2=InvalidData`, `3=PermissionDenied`, `4=ReadOnly`, `5=TooLarge`, `6=Internal`, `7=MissingChild`, `8=Conflict`.

### 3.3 Transport Abstraction, Authentication & Safe Connection Pooling
- **Mandatory `OP_HELLO` + Principal Isolation:** Every connection MUST complete `OP_HELLO` before any other opcode (default-deny for unauthenticated TCP; writable TCP requires `--auth-token` or loopback-only bind; `AF_VSOCK` requires explicit allowed CID list when enabled, mapping peer CID → principal; Unix socket `0600` maps `SO_PEERCRED` UID → principal).
- **Safe Pin Names (zero path traversal):** `CasStore::validate_root_name(name)` enforces `^[A-Za-z0-9_-][A-Za-z0-9._-]{0,63}$` (rejecting `.`, `..`, `/`, `\`, NUL) at the store boundary, storing pins inside `roots/<principal>/<name>.root` using `openat + O_NOFOLLOW`.
- **Strict Connection Reuse & Retry Contract:**
  - Exclusive 1-in-flight RPC per checked-out connection (bounded pool of active + idle connections).
  - A connection is returned to the pool **ONLY** after its terminal `FLAG_EOF` response frame is completely consumed and `req_id` matches. Any short read, timeout, malformed frame, `req_id` mismatch, or mid-stream error **immediately drops/closes** the connection (zero stream desync!).
  - Retries: `GET_*` and `HAS_OBJECTS` retry once on a fresh connection with fresh staging; immutable `PUT_*` replays only as verified content-addressed idempotent writes; `PIN_ROOT` is safe to retry thanks to CAS `expected_old` + same-value idempotency.

### 3.4 Server-Enforced Closure & Crash-Safe `SNAPSHOT` Delta Push (`push_tree_delta`)
- **Server-side closure invariant (no dangling roots!):**
  - `OP_PUT_META` verifies every direct child referenced by the shard/extent already exists in the server CAS (and for `DirShard`, that child `DirShard`/`ExtentShard`s are already marked **complete**). Missing any child returns `ERR_MISSING_CHILD`.
  - A shard is marked **complete** only after closure verification succeeds; `OP_HAS_OBJECTS` returns `1` for metadata shards **only** if complete (preventing lazy-cache false positives!).
  - Active RPC upload sessions hold a GC upload lease on recently uploaded objects so `gc_sweep` cannot evict an unpinned object mid-push.
  - `CasStore::mark_dir_tree` uses an **iterative** explicit stack bounded by `MAX_NAMESPACE_DEPTH + MAX_ROUTING_DEPTH` (eliminating recursive stack-overflow DoS!).
- **Client delta push (`push_tree_delta`):**
  - Uses **local-only CAS reads** (`read_local_dir_shard` / `open_local_blob` — never `ensure_*`, preventing fetch-back loops!).
  - Queries `OP_HAS_OBJECTS` in batches (pruning subtrees whose `DirShard` is reported complete; if a later `OP_PUT_META` ever returns `ERR_MISSING_CHILD`, falls back to walking and uploading that subtree).
  - Uploads strictly bottom-up: `Blobs/Chunks` → `ExtentShards` → deepest-first `DirShards` → `OP_PIN_ROOT` (CAS).

---

## 4. Mode-Aware Off-Ring Async Fault Worker Pool (`merklefs-fuse`)

### 4.1 `libfuse 3.18.3` `io_uring` Teardown Safety Finding
Inspection of `libfuse 3.18.3` (`fuse_uring.c` / `fuse_loop_mt.c`) shows that in `io_uring` mode, `struct fuse_req` is embedded inside `struct fuse_ring_ent` and `fuse_uring_stop()` cancels ring threads and frees ring entries without waiting for deferred off-thread replies. By contrast, in classic `/dev/fuse` multi-threaded mode, `FuseReq` is heap-allocated and off-thread `fuse_reply_*` is fully safe while the session is alive.

Therefore, `merklefs-fuse` enforces a **100% UAF-free, transport-aware dispatch policy**:
- **`FuseTransportMode::IoUring` (default for local / low-latency host-vsock CAS):** Replies inline on the per-CPU `io_uring` ring thread (never sets `FUSE_CONN_FLAG_SINGLE_ISSUER` unless inline; zero UAF risk on `libfuse 3.18.3`).
- **`FuseTransportMode::ClassicAsync` (recommended for high-latency remote TCP caches; selectable via `--async-faults`):** Enables `AsyncFaultPool` (`max(16, 2 * nproc)` workers, non-blocking `try_send` with bounded queue sized `>= 4096` returning `ENOMEM` if saturated — never blocking a FUSE loop thread!):
  - **Pin-first local fast path (zero `stat` TOCTOU race!):** `cb_lookup`, `cb_open`, `cb_read`, `cb_write`, `cb_opendir`, `cb_create`, `cb_mkdir`, `cb_symlink`, `cb_setattr` run against a local-only CAS path returning either an already-pinned `Arc<ValidatedShard>` / `CasFd` hit (replied inline!) or `WouldFault` (dispatched with owned copied `name`/`data` bytes to `AsyncFaultPool`!).
  - **`PendingReq` RAII guard:** Every dispatched `FuseReq` is wrapped in `PendingReq` inside `catch_unwind`; guarantees **exactly one** terminal reply (`Drop` replies `EIO` if a worker panics) and tracks `inflight_async: AtomicUsize`.
  - **Safe shutdown order (zero UAF, zero deadlock):**
    1. Set `shutting_down = true` (new callbacks reply `EIO` immediately inline).
    2. Unmount FUSE mountpoint (`umount` / `umount -l`) while loop is still draining.
    3. Cancel active remote RPCs (via `CasRpcClient::cancel_all` closing pooled sockets) and **drain/join all `AsyncFaultPool` workers** (`inflight_async == 0`).
    4. Exit & join `loop_thread`, stop `inval_thread`, then call `mk_session_unmount_and_destroy`.
  - Also fixes `server.rs` `cb_open`/`cb_create` error rollback so a consumed `FuseReq` is never passed to `mk_passthrough_close` after `mk_reply_open` fails!

---

## 5. Atomic Per-Inode `attr_timeout` on `--rw` Mounts

- **Single locked snapshot `(InodeAttrs, is_immutable_base)`:** `MountInstance::lookup_with_meta` and `getattr_with_meta` return both `InodeAttrs` and `is_immutable_base: bool` under **one** lock acquisition (O(1) check: `!rec.unlinked && !active.dirty_inodes.contains(&ino)` and unmodified `BaseBlob`/`BaseInline` file — never scanning `active.entries` and never taking a second lock!).
- **Timeout rules:**
  - `--ro` mounts: `entry_timeout = 60.0s`, `attr_timeout = 60.0s`.
  - `--rw` mounts: `entry_timeout = 1.0s` (never 60s on mounts supporting `SWAP_SUBTREE`!), `attr_timeout = 60.0s` for unmodified `BaseFile`s, **`0.0s`** for `DirtyScratch`, `Chunked`, `meta_dirty`, and directories.
- **Explicit invalidation (`len = -1`):**
  - Fix `mk_notify_inval_inode` in `merklefs-fuse` to pass `len = -1` (invalidating attributes AND cached pages, not `0`!).
  - On `SWAP_SUBTREE`: release global `state.mounts` lock before `swap_subtree` (never hold global map lock across shard faults!), and synchronously wait for the off-thread invalidator to deliver BOTH `notify_inval_entry(parent, leaf)` AND `notify_inval_inode(parent, 0, -1)` before replying `Ok` to the RPC!

---

## 6. Verification & Benchmark Plan

1. **Unit & Wire Protocol Tests (`crates/merklefs-cas-rpc`):**
   - Roundtrip all 8 opcodes over Unix socket and TCP (`GET_META`, `GET_BLOB` multi-chunk streaming, `HAS_OBJECTS` bitset, `PUT_META`, `PUT_BLOB`, `PIN_ROOT`/`GET_ROOT`).
   - Negative security tests: wrong auth token (`PermissionDenied`), `--read-only` server rejecting `PUT_*` (`ReadOnly`), tampered payload digest rejected by both server on `PUT` and client on `GET`, oversized frame rejected (`TooLarge`), mid-stream disconnect reconnect recovery.
2. **Cross-Host Lazy Sandbox E2E Test (Live Linux 6.18 FUSE):**
   - Start `merklefs-casd` (Host CAS) + **Sandbox A** (`merklefsd` #1, cold CAS A) + **Sandbox B** (`merklefsd` #2, cold CAS B).
   - Ingest a multi-subdir tree into Host CAS, mount lazily on Sandbox A (assert 0 blobs fetched until read!), read 1 file, edit 3 files + create 1 new file, run `snapshot --push --pin turn1` (assert `OP_HAS_OBJECTS` skips untouched subtrees and pushes ONLY the new shards/blobs!).
   - Cold-mount `turn1` on Sandbox B (empty CAS B), verify all edits appear and untouched blobs stay un-hydrated until read!
3. **Async Fault Isolation Test (Live Linux 6.18 FUSE):**
   - Inject `150 ms` remote latency on `/slow_remote.bin` while `/fast_cached.txt` is already in local `ShardCache`.
   - Launch 8 concurrent readers on `/slow_remote.bin` and simultaneously run 500 sequential reads on `/fast_cached.txt` — assert `/fast_cached.txt` completes with `< 2 ms` p99 latency (proving zero ring-thread head-of-line blocking!).
4. **`--rw` W3 Speedup Benchmark:**
   - Re-run A3 (`10K × 8 KiB` and `10K × 2 KiB` on `--rw` mount) and verify throughput jumps from `69.1k / 102.6k` up toward `--ro`'s `~118k / ~172k files/s`!
