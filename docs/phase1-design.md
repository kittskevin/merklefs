# Phase 1 Design Doc: `merklefs` Userspace Core (Rust)

**Status:** Draft / Implementation Spec  
**Date:** 2026-11-26  
**Prerequisite:** [Phase 0 Results & Architectural Assessment](phase0-results.md)  
**Parent Architecture:** [Architecture & Design Doc](design.md)

---

## 1. Scope, Goals & Non-Goals

Phase 1 delivers the complete, format-agnostic **`merklefs` core** in safe Rust on Linux 6.14+, applying the empirical fast-path rules validated in Phase 0 and establishing the exact binary/storage boundaries required if Phase 2 ever moves hot-path `lookup`/`open` into FUSE-BPF or a kernel module.

### In Scope (Phase 1 Core)
1. **`merklefs-format`:** Frozen canonical binary directory shard format (`DirShard`), content-defined Prolly-tree splitting for huge directories, chunked extent tables (`ExtentShard`), optional inline tiny-file payloads, and a strict zero-copy validator with mandatory BLAKE3 verification.
2. **`merklefs-cas`:** Host-wide shared NVMe Content-Addressed Store (shards, blobs, chunks), domain-separated streaming BLAKE3 hashing, crash-safe staging (`RENAME_NOREPLACE` + directory `fsync`), bounded validated shard cache, detached single-flight fault coalescing returning pinned `CasFd` leases, explicit GC/pinning rules, and background prehydration.
3. **`merklefs-delta`:** Per-mount in-daemon CoW Delta Map (`Present`, `Whiteout`, `SubtreeBind`), separated dentry vs. inode lifetime (proper orphan unlinked-open-fd handling), stable `st_ino` across copy-up and `ADVANCE_BASE`, O(1) `FICLONE` reflinks (plus zero-copy `O_TRUNC`, metadata-only dirty overrides, and per-chunk CoW for chunked files), O(1) directory rename, immutable `FrozenLayer` snapshots via seal-time `FICLONE`, and atomic `SWAP_SUBTREE`.
4. **`merklefs-fs`:** OS-agnostic VFS state machine combining `merklefs-format`, `merklefs-cas`, and `merklefs-delta` over a transport-neutral typed `ObjectFetcher` seam (`GetMetadata` + `GetPayload`).
5. **`merklefs-fuse`:** Linux FUSE low-level frontend targeting `libfuse 3.18+` with **FUSE-over-`io_uring`**, an off-ring async worker pool for slow ops, a strict per-inode kernel I/O-mode state machine honoring `fs/fuse/iomode.c`, LRU-bounded/refcounted `FUSE_PASSTHROUGH` `backing_id` management, and graceful fallback to classic `/dev/fuse`.
6. **`merklefsd` & `merklefs` CLI:** Single multi-mount host daemon with a `SO_PEERCRED`-authenticated (`0600`) Unix-socket control plane (`ingest-dir` via `SCM_RIGHTS` dirfd, `mount`, `unmount`, `snapshot`, `clone`, `swap-subtree`, `prehydrate`, `stats`).

### Explicitly Out of Scope for Phase 1
- **`merklefs-git` (Git adapter & `.git/index` synthesis):** Deferred until the core engine is built, verified, and benchmarked. Phase 1 uses a built-in **local directory ingester** (`ingest-dir`) and synthetic/manifest tree builder to drive tests and benchmarks.
- **Hard links (`link(2)`), special device/FIFO/socket nodes (`mknod(2)`), and xattrs (`setxattr(2)`):** Explicitly return `EOPNOTSUPP` (never `ENOSYS`, which the kernel caches permanently for the connection). `ingest-dir` flattens hard-linked regular files into independent entries sharing the same `content_id` (`nlink = 1`) and skips/reports non-regular/non-dir/non-symlink nodes cleanly.
- **Writable `MAP_SHARED` `mmap` during `SNAPSHOT`:** Cannot be frozen in userspace FUSE without kernel `freeze_super`; Phase 1 requires agent-harness quiesce (or `--strict-posix` mode) for crash-consistent snapshots of writable `MAP_SHARED` files (tracking `docs/design.md` §10 Q1).
- **OCI container image / remote S3 adapters:** The `ObjectFetcher` trait is designed for them, but only local/mock remote sources are implemented in Phase 1.
- **Kernel module / FUSE-BPF (Phase 2):** Gated on real workload profiling against Phase 1 (per `docs/phase0-results.md` §5).
- **Windows ProjFS / WinFsp frontend:** Kept straightforward by keeping `merklefs-format`, `merklefs-cas`, `merklefs-delta`, and `merklefs-fs` OS-agnostic, but not wired in Phase 1.

---

## 2. Crate Architecture & Phase 2 Seam

Phase 1 splits the workspace strictly along the **future kernel/userspace narrow waist** so ~70–80% of the codebase remains untouched if Phase 2 introduces FUSE-BPF or `merklefs.ko`:

```mermaid
flowchart TB
    CLI["merklefs (CLI)"] -->|"Unix socket JSON-RPC"| DAEMON["merklefsd (multi-mount host daemon)"]

    subgraph Frontend["OS Transport Layer (swappable in Phase 2)"]
        FUSE["merklefs-fuse (libfuse 3.18+ low-level: io_uring + selective FUSE_PASSTHROUGH)"]
    end

    subgraph CoreVFS["Portable VFS Engine (reference oracle in Phase 2)"]
        FS["merklefs-fs (VFS ops, inode table, snapshot/subtree coordinator)"]
        DELTA["merklefs-delta (active/frozen CoW Delta Map, FICLONE, whiteouts, subtree binds)"]
    end

    subgraph NarrowWaist["Frozen Narrow Waist (100% unchanged in Phase 2)"]
        FMT["merklefs-format (DirShard, Prolly split, ExtentShard, zero-copy validator)"]
        CAS["merklefs-cas (shared NVMe CAS, shard cache, single-flight coalescing, ObjectFetcher)"]
    end

    DAEMON --> FUSE
    DAEMON --> FS
    FUSE --> FS
    FS --> DELTA
    FS --> CAS
    DELTA --> CAS
    CAS --> FMT
    FS --> FMT
```

### Workspace Layout
```text
crates/
├── merklefs-format/      # Pure no-I/O binary codecs + strict validator (zero OS deps)
├── merklefs-cas/         # Shared NVMe CAS, shard cache, single-flight coalescer, ObjectFetcher
├── merklefs-delta/       # Per-mount CoW Delta Map, scratch allocator, FICLONE, snapshot sealing
├── merklefs-fs/          # Multi-mount VFS engine + snapshot materializer + dir ingester
├── merklefs-fuse/        # Thin safe Rust bindings over libfuse 3.18+ (io_uring + passthrough)
└── merklefs-cli/         # `merklefsd` daemon and `merklefs` control CLI binaries
```

---

## 3. Canonical Binary Formats (`merklefs-format`)

All on-disk and in-cache metadata uses **little-endian, explicit-offset, zero-pointer binary blocks** decoded via checked little-endian reads (never unchecked native struct casts). Every shard is validated once on load in O(N) and binary-searched in O(log N) directly from mapped bytes.

### 3.1 Content Addressing (`Hash256`) & Fixed Format Constants
Every immutable object is identified by a 32-byte **domain-separated streaming BLAKE3** digest (`Hash256([u8; 32])`, computed via `blake3::Hasher::new_derive_key(context)` + streaming `.update(...)` so multi-GB blobs never buffer in RAM):
- Directory shard: context `"merklefs.dir_shard.v1"`
- Extent table shard: context `"merklefs.extent_shard.v1"`
- Blob / chunk payload: context `"merklefs.blob.v1"`

To guarantee **canonical, history-independent Merkle roots** across `ingest-dir` and `SNAPSHOT`, encoding thresholds are **frozen format-v1 constants** (not per-invocation CLI flags):
- `MAX_SHARD_BYTES = 262_144` (256 KiB hard cap enforced by validator)
- `INLINE_MAX_BYTES = 4_096` (regular files `<= 4 KiB` are always inlined into their parent `DirShard`)
- `CHUNK_THRESHOLD_BYTES = 16 * 1024 * 1024` (regular files `> 16 MiB` are always encoded as `ExtentShard`)
- `DEFAULT_CHUNK_SIZE = 4 * 1024 * 1024` (4 MiB fixed chunks)
- `MAX_ROUTING_DEPTH = 16` (internal directory-tree depth cap, independent of `MAX_NAMESPACE_DEPTH = 64`)

### 3.2 Canonical Directory Shard (`DirShard`)

```text
Offset  Size           Field / Section
------  -------------  ----------------------------------------------------
0       64 B           DirShardHeader (fixed, explicit LE offsets)
64      64 * N B       DirEntry[0..N-1] (strictly sorted by raw name bytes)
...     string_len B   String Pool (raw non-empty filename bytes, tightly packed in entry order)
...     inline_len B   Inline Payload Pool (symlink targets + tiny files <= 4 KiB, tightly packed)
```

#### `DirShardHeader` (64 bytes, little-endian)
| Offset | Type | Field | Description |
|---:|---|---|---|
| `0` | `[u8; 4]` | `magic` | `b"MKDS"` |
| `4` | `u16` | `version` | `1` |
| `6` | `u16` | `flags` | Bit 0: `SHARD_FLAG_RADIX_INTERNAL` (internal routing node); bits `1..15` must be `0` |
| `8` | `u32` | `entry_count` | Number of `DirEntry` records (`N`; must be `>= 1` if `SHARD_FLAG_RADIX_INTERNAL`) |
| `12` | `u32` | `entries_off` | Byte offset of `DirEntry[0]` (must be `64`) |
| `16` | `u32` | `string_pool_off` | Must equal `64 + 64 * entry_count` (zero slack bytes) |
| `20` | `u32` | `string_pool_len` | Byte length of filename string pool |
| `24` | `u32` | `inline_pool_off` | Must equal `string_pool_off + string_pool_len` (zero slack bytes) |
| `28` | `u32` | `inline_pool_len` | Byte length of inline payload / symlink target pool |
| `32` | `u32` | `total_len` | Must equal `inline_pool_off + inline_pool_len` and `<= MAX_SHARD_BYTES` |
| `36` | `u32` | `crc32c` | Castagnoli CRC32C of the shard with this field zeroed (fast corruption check; never replaces BLAKE3) |
| `40` | `[u8; 24]` | `reserved` | Must be zero in v1 |

#### `DirEntry` (64 bytes, little-endian)
| Offset | Type | Field | Description |
|---:|---|---|---|
| `0` | `u32` | `name_off` | Offset within `string_pool` (canonical: packed strictly in entry order) |
| `4` | `u16` | `name_len` | Byte length of raw Linux filename (`1..=255`; arbitrary bytes excluding `/` and `\0`) |
| `6` | `u8` | `kind` | `1=File`, `2=Dir`, `3=Symlink`, `4=RadixChild` |
| `7` | `u8` | `flags` | Bit 0: `ENTRY_FLAG_CHUNKED`, Bit 1: `ENTRY_FLAG_INLINE`; bits `2..7` must be `0` |
| `8` | `u32` | `mode` | POSIX permission bits ONLY (`mode & !0o7777 == 0`; `0` for `RadixChild`; `0o777` for `Symlink`) |
| `12` | `u32` | `inline_off` | Offset within `inline_pool` (when `ENTRY_FLAG_INLINE` or `Symlink`; must be `0` otherwise) |
| `16` | `u64` | `size` | Logical file size (or symlink target length; must be `0` for `Dir`/`RadixChild`) |
| `24` | `i64` | `mtime_ns` | Modification time in nanoseconds since UNIX epoch (`0` for `RadixChild`) |
| `32` | `[u8; 32]` | `target_id` | `Dir` / `RadixChild`: child `shard_id`; `File`: `content_id` (or `extent_shard_id` if `CHUNKED`, or BLAKE3 blob hash of inline payload if `INLINE`); `Symlink`: all zero |

**Why inline tiny payloads (`ENTRY_FLAG_INLINE`, `≤ 4 KiB`):**  
Phase 0 measured a **3.8–7.8× gap** on W3 small-file open+read storms. Inlining tiny read-only files and symlink targets inside `DirShard` lets `open()` + `read()` serve bytes straight from the already-cached `DirShard` in RAM with zero CAS `open()` and zero `FUSE_DEV_IOC_BACKING_OPEN` ioctls.

### 3.3 Content-Defined Multi-Level Prolly Tree for Large Directories
Fixed-stride splitting (e.g., every 1,024 entries) would shift every downstream leaf on a single insertion at the start of a huge directory, breaking O(changed) snapshots and CAS deduplication. Instead, large directories use a **deterministic, edit-local multi-level Prolly tree**:
- **Canonical boundary rule:** Scan sorted entries; end a leaf shard after entry `i` whenever:
  1. `entries_in_leaf >= MIN_LEAF_ENTRIES (32)` AND `(blake3(entry[i].name)[0..4] as u32 & 0xFF) == 0` (average ~256 entries/leaf), **OR**
  2. adding `entry[i+1]` would exceed `MAX_LEAF_ENTRIES (1,024)` or `MAX_SHARD_BYTES (256 KiB)`.
- If a directory fits in one leaf (`≤ MAX_LEAF_ENTRIES` and `≤ MAX_SHARD_BYTES`), it is stored as a single leaf shard (`flags == 0`).
- Otherwise, each child shard is represented in a parent internal shard (`SHARD_FLAG_RADIX_INTERNAL`) by a `RadixChild` entry whose `name` is the **exact minimum key** of that child subtree and whose `target_id` is the child's `shard_id`. The exact same Prolly boundary rule applies recursively to internal levels until one root shard remains (supporting millions of entries under `MAX_SHARD_BYTES` with `depth ≤ 3`).
- **Properties:**
  - **Edit-local:** Inserting or deleting 1 file in a 500,000-entry directory rewrites only **O(log N)** shards (typically 1–2 leaves + 1–2 internal nodes), preserving CAS deduplication across snapshots.
  - **History-independent:** Two different edit histories reaching the same final directory entries produce the **exact same `root_shard_id`**.
- **Safe `lookup(name)` (multi-level, zero underflow):**
  ```rust
  let mut cur = root_shard;
  let mut depth = 0;
  while cur.is_radix_internal() {
      depth += 1;
      if depth > MAX_ROUTING_DEPTH { return Err(FormatError::MaxDepthExceeded); }
      let idx = cur.entries().partition_point(|e| e.name <= name);
      if idx == 0 {
          return Ok(None); // name sorts before first child's minimum key -> ENOENT
      }
      let child_entry = cur.entry(idx - 1);
      let next_bound = cur.get_entry(idx).map(|e| e.name);
      cur = cas.ensure_shard(child_entry.target_id)?;
      // Verify routing range invariant on descent:
      cur.verify_child_bounds(child_entry.name, next_bound)?;
  }
  Ok(cur.binary_search(name))
  ```

### 3.4 Chunked Extent Table (`ExtentShard`)
Files with `size > CHUNK_THRESHOLD_BYTES (16 MiB)` set `ENTRY_FLAG_CHUNKED` and point `target_id` to an `ExtentShard` (explicit 32-byte naturally aligned little-endian header):

| Offset | Type | Field | Description |
|---:|---|---|---|
| `0` | `[u8; 4]` | `magic` | `b"MKEX"` |
| `4` | `u16` | `version` | `1` |
| `6` | `u16` | `flags` | Must be `0` in v1 |
| `8` | `u32` | `chunk_size` | Power-of-two in `[64 KiB, 16 MiB]` (canonical v1: `4 MiB`) |
| `12` | `u32` | `chunk_count` | Must equal `ceil(file_size / chunk_size)` (`>= 1`) |
| `16` | `u64` | `file_size` | Exact logical file size (must match parent `DirEntry.size`) |
| `24` | `u32` | `crc32c` | Castagnoli CRC32C of entire extent shard with this field zeroed |
| `28` | `u32` | `reserved` | Must be `0` |
| `32` | `[Hash256; chunk_count]` | `chunk_ids` | `Hash256::ZERO` denotes a sparse zero-filled hole (never fetched!) |

- Final chunk length is `file_size - (chunk_count - 1) * chunk_size` (short, unpadded); all prior chunks are exactly `chunk_size`.
- Total extent shard length must equal `32 + 32 * chunk_count` (verified via `checked_mul`/`checked_add`) and be `<= 4 MiB` (supports up to `512 GiB` files at 4 MiB chunks).

### 3.5 Strict Zero-Copy Validator (`ValidatedShard::parse` & `ValidatedExtent::parse`)
Every shard loaded from disk or received from a remote adapter passes strict validation **before** entering the shared Shard Cache:
1. **Mandatory digest check:** Computed domain-separated BLAKE3 digest **must equal** the requested `Hash256` (CRC32C is checked as well, never as a substitute).
2. **Checked arithmetic & size caps:** All offset/length sums use `checked_add`/`checked_mul`; `total_len == bytes.len()` and `<= MAX_SHARD_BYTES`.
3. **Canonical layout:** Exact contiguous section offsets (`entries_off == 64`, zero slack bytes, zeroed reserved fields, unknown flag bits rejected), and string/inline pools tightly packed in entry order.
4. **Per-entry invariants:**
   - `name_len` in `1..=255`; raw bytes contain no `b'/'` or `b'\0'`, and name is neither `b"."` nor `b".."`.
   - **Strictly increasing raw byte order:** `name[i] > name[i-1]`.
   - `RadixChild` entries allowed *only* when `SHARD_FLAG_RADIX_INTERNAL` is set (and vice versa).
   - Legal flag combinations only: `CHUNKED` and `INLINE` are mutually exclusive and valid *only* for `kind == File`.
   - Unused fields strictly zeroed (`mode & !0o7777 == 0`; `RadixChild` has `mode=0, size=0, mtime_ns=0, inline_off=0`; `Symlink` has `target_id == ZERO`; `Dir` has `size=0, inline_off=0`).
   - For `ENTRY_FLAG_INLINE`: `size <= INLINE_MAX_BYTES`, `inline_off + size <= inline_pool_len`, and streaming BLAKE3 of the inline slice equals `target_id`.
   - On Prolly descent, child's first key equals the parent separator and child's last key is strictly less than the next sibling separator.

---

## 4. Shared Local NVMe CAS & Fault Plane (`merklefs-cas`)

### 4.1 On-Disk Layout
A single CAS root serves all mounts on a host:

```text
<cas_root>/
├── shards/<h[0..2]>/<h[2..4]>/<hex>.shard     # Immutable DirShard files (0444)
├── extents/<h[0..2]>/<h[2..4]>/<hex>.ext      # Immutable ExtentShard files (0444)
├── blobs/<h[0..2]>/<h[2..4]>/<hex>.blob       # Immutable plain data blobs / chunks (0444)
├── roots/<name>.root                          # Durable pinned snapshot/ingest root records
└── tmp/                                       # Private staging dir on the SAME filesystem
```

- **Filesystem requirement:** `<cas_root>` and `<scratch_root>` MUST reside on the same filesystem (XFS or btrfs recommended on production hosts; ext4 works with `copy_file_range` fallback). Note: under XFS project quotas, cross-project `rename` fails with `EXDEV`, so snapshot promotion always uses `FICLONE` into `cas/tmp` + `rename` rather than renaming a scratch file directly into CAS.

### 4.2 Crash-Safe Atomic Publication & `fs-verity` Policy
`CasStore::publish_blob` / `publish_shard` / `publish_extent`:
1. Write payload into `<cas_root>/tmp/<pid>-<seq>.tmp` while streaming domain-separated BLAKE3 and tracking exact byte length.
2. Verify computed BLAKE3 equals `expected_id` (when faulting a requested ID) and verify exact byte length (for extents/chunks).
3. `fdatasync(tmp_fd)`, `fchmod(tmp_fd, 0o444)`, and **close the writable fd** (zero writable descriptors or mappings remain).
4. Optional `fs-verity`: only enabled if startup probing confirms `FS_IOC_ENABLE_VERITY` succeeds on a reopened `O_RDONLY` fd **and** `FICLONE` from a verity-enabled source succeeds on the host filesystem (otherwise blobs rely on mandatory publish-time BLAKE3 verification).
5. Create fan-out parent directories (`aa/bb`) if absent (and `fsync` their parent on creation), then atomically publish via `renameat2(tmp_path, final_path, RENAME_NOREPLACE)`:
   - On `EEXIST`: open the existing winner, verify its size and BLAKE3 (or verity digest) before reusing it; if corrupt, unlink the impostor and retry.
   - Always `fsync` the destination parent directory before acknowledging durable publication.
6. **Daemon startup recovery:** Sweep and unlink all leftover files in `cas/tmp/` and orphaned mount scratch dirs. If a daemon runs in explicit `--ephemeral-no-fsync` test mode, an unclean shutdown marker triggers CAS wipe-or-verify on restart so torn files can never poison valid hashes.

### 4.3 Transport-Neutral Fault Seam, Single-Flight Coalescing & GC/Pinning
To keep the Phase 2 kernel/FUSE-BPF seam clean, `merklefs-cas` exposes a **typed two-family interface** (`GetMetadata` + `GetPayload`) returning **pinned `CasFd` leases** (never bare paths that GC could unlink before open!):

```rust
pub enum MetaKind { DirShard, ExtentShard }

pub trait ObjectFetcher: Send + Sync {
    fn fetch_metadata(&self, kind: MetaKind, id: Hash256) -> Result<Vec<u8>, CasError>;
    fn fetch_payload(&self, id: Hash256, staging: &mut StagingWriter) -> Result<(), CasError>;
}

/// Open O_RDONLY fd pinned against GC eviction while held.
pub struct CasFd { file: File, id: Hash256, size: u64, _pin: GcPinGuard }
```

- **Host-wide Shard Cache:** Sharded concurrent LRU (`N` buckets, default `256 MiB` metadata budget) storing `Arc<ValidatedShard>` and `Arc<ValidatedExtent>`. Inline reads hold the `Arc<ValidatedShard>` across the reply copy so eviction can never race a reader.
- **Detached Single-Flight Coalescer (`InFlightTable`, keyed by `(ObjectKind, Hash256)`):**
  - The fetch runs on a **dedicated bounded fault worker pool** (never on a FUSE `io_uring` ring thread, and with foreground capacity reserved separately from background prehydration!).
  - An RAII `Drop` guard on the leader task guarantees that any panic or abnormal exit publishes `Err(CasError::Cancelled)` and wakes all waiters via a non-poisoning lock (`parking_lot::Mutex` + `Condvar`).
  - Individual waiter cancellation (`EINTR` / FUSE `INTERRUPT`) detaches only that waiter; the flight continues to populate CAS for remaining waiters.
  - Errors are **never** cached—on failure the flight slot is removed before waking waiters.
  - Every `ensure_blob(id)` returns a verified, open **`CasFd`** directly so 50 concurrent waiters share **one** fetch and receive pinned fds with zero path-unlink race.
- **GC & Eviction Separation:**
  - **Local-only objects** (created by `ingest-dir` or un-replicated `SNAPSHOT`s) are marked **non-evictable** until replicated or explicitly released via root unpinning.
  - **Refillable remote-cached objects** may be evicted under disk pressure via mark-and-sweep respecting all active pin roots: every mount's `base_root`, every in-flight `FrozenLayer`, retained `roots/*.root`, active `CasFd` leases, and in-flight publications. Eviction only ever `unlink`s (never truncates/mutates in place) and accounts for unlinked-but-still-open inode blocks.
- **Safe live prehydration:** `Prehydrator` uses a low-priority background pool calling `ensure_shard`/`ensure_blob` + optional `POSIX_FADV_WILLNEED` directly against `CasStore`—never touching any mount's delta state.

---

## 5. In-Daemon CoW Delta Map, Inode Model & Namespace Semantics (`merklefs-delta`)

### 5.1 Separating Dentries, Inode Identity, and FUSE Lifetime
Every mount keeps **zero Linux-FUSE-specific fields** inside `merklefs-delta` (backing IDs live exclusively in `merklefs-fuse`).

- **Inode numbering (Phase 2 compatible & bounded memory):**
  - `InodeId(u64)`: `1` is mount root (never forgotten).
  - Base entries receive deterministic mount-local IDs derived from `(shard_slot_id << 32) | entry_idx` (high bit `0`), keeping base lookup compatible with a future in-kernel/FUSE-BPF fast path and avoiding unbounded growth during full-tree walks once unpinned base inodes are reclaimed on `forget`.
  - Newly created entries receive monotonic synthetic IDs with high bit `1` (`SYNTHETIC_INO_BIT | seq`, never reused without a generation bump).
  - Single-flight dentry instantiation (`(parent_ino, raw_name) -> InodeId`) uses atomic check-and-insert under the mount lock so concurrent lookups can never allocate two `InodeId`s for the same entry.
- **Stable `st_ino` invariant:** When a `BaseFile` undergoes CoW copy-up into a `DirtyFile`—or when a `DirtyFile` is promoted back to `BaseFile` during `ADVANCE_BASE`—its `InodeId` **never changes**.
- **Separate reference counts:** Every live `InodeRecord` tracks:
  - `nlookup: AtomicU64` (kernel dentry/inode lookup references, decremented by batched `FORGET`)
  - `open_handles: AtomicU64` (active open file handles)
  - `unlinked: bool` (removed from namespace, kept alive until `nlookup == 0 && open_handles == 0`)
- **Full parent ancestry (`parent_of: HashMap<InodeId, (InodeId, Vec<u8>)>`):** Populated for **all instantiated directories** (both `BaseDir` and `DirtyDir`), enabling complete `rename` cycle checks and ancestor path-copying through unmodified `BaseDir`s.
- **Inode states (portable, zero FUSE coupling):**

```rust
pub enum FileBacking {
    /// Unmodified base blob in shared CAS.
    BaseBlob { content_id: Hash256, size: u64 },
    /// Unmodified tiny file stored inline inside a pinned ValidatedShard.
    BaseInline { shard: Arc<ValidatedShard>, inline_off: u32, size: u32, content_id: Hash256 },
    /// Unmodified or partially dirtied chunked file (> 16 MiB): only modified 4 MiB chunks are copied up!
    Chunked {
        base_extent: Arc<ValidatedExtent>,
        dirty_chunks: HashMap<u32, Arc<File>>, // chunk_idx -> per-chunk scratch fd
        logical_size: u64,
    },
    /// Writable single-file scratch backing (owned File fd, NOT just path, so unlinked open fds stay valid!).
    DirtyScratch {
        file: Arc<File>,
        scratch_path: PathBuf,
        generation: u64,
    },
}

pub enum InodeState {
    File { backing: FileBacking, attrs: InodeAttrs, meta_dirty: bool },
    Dir { base_shard: Option<Hash256>, attrs: InodeAttrs, meta_dirty: bool },
    Symlink { target: Arc<[u8]>, attrs: InodeAttrs },
}
```

### 5.2 Two-Layer Delta Stack (`active` + Immutable `FrozenLayer`)
Each mount owns:
- `base_root: Hash256` + `base_epoch: u64`
- `active: DeltaLayer` (live mutable delta)
- `frozen: Option<Arc<FrozenLayer>>` (strictly immutable point-in-time snapshot currently being materialized)

**Single source of truth for opacity:** Opacity lives **only** in each layer's `opaque_dirs: HashSet<InodeId>` (never duplicated on `InodeState`).

Each `DeltaLayer` stores:
- `entries: HashMap<(InodeId, Vec<u8>), DeltaEntry>` (`Present(InodeId)`, `Whiteout`, `SubtreeBind { ino, shard_id }`)
- `opaque_dirs: HashSet<InodeId>`
- `dirty_inodes: HashSet<InodeId>`

**Crucial distinction:** Unlike `active`, **`FrozenLayer` never dereferences live `inodes[ino]`!** At seal time it captures:
- Cloned `entries` and `opaque_dirs`
- An immutable `frozen_inodes: HashMap<InodeId, FrozenInode>` containing point-in-time `attrs` (from live `fstat`), immutable private `FICLONE`d scratch `Arc<File>` clones (never exposed to live writers!), immutable dirty chunk clones, symlink targets, and directory `base_shard`s
- A snapshot of `parent_of` for all dirty/modified paths

### 5.3 Unified Layer Resolution (`lookup` & `readdir`)
Both `lookup` and `readdir` share **one** atomic resolution rule taken under a single mount read-generation snapshot `(base_epoch, base_root, Arc<FrozenLayer>, active_snapshot)`—never holding the mount lock across any shard fault (if a shard miss occurs, release the lock, fault via `CasStore`, and revalidate `base_epoch` if needed):

1. Check `active.entries[(parent_ino, name)]`:
   - `Whiteout` → `ENOENT`
   - `Present(ino)` / `SubtreeBind { ino, .. }` → return `ino`
   - If `parent_ino ∈ active.opaque_dirs` → stop (`ENOENT`, hides both `frozen` and `base_shard`!)
2. If `frozen` exists, check `frozen.entries[(parent_ino, name)]` identically, stopping at `frozen.opaque_dirs`.
3. If `parent_ino` has a `base_shard`, run multi-level Prolly `lookup(name)` (Section 3.3), atomically instantiate or look up `(parent_ino, name) -> ino`, and return `ino`.

**Stable `readdir` (zero infinite loops, safe under concurrent `rm -rf`):**
- On `opendir(dir_ino)`, build and pin a `DirHandle` to the FUSE `fh` (freed on `releasedir`), pinning the `Arc` base root shard(s) plus a snapshot of `frozen`/`active` overrides for that directory.
- Always emit `.` (**cookie `1`**, `ino = dir_ino`) and `..` (**cookie `2`**, `ino = parent_of[dir_ino]` or `1` for root).
- Subsequent entries use strictly monotonic non-zero cookies (`>= 3`) tied to that pinned `DirHandle` (using a streaming merge iterator over the Prolly leaf cursor + sorted `frozen`/`active` overlay maps so huge unmodified directories do not materialize a 500k-entry `Vec` on `opendir`). Cookie `0` is strictly reserved for "start of directory" per FUSE protocol.

### 5.4 Copy-on-Write, Metadata-Only Edits, `O_TRUNC`, & Chunked CoW
- **Metadata-only mutations (`chmod`, `utimens`):** Update `attrs` and set `meta_dirty = true` in `active` **without copying file data** (O(1) even on ext4!).
- **`O_TRUNC` / `truncate(0)` on `BaseBlob` / `BaseInline` / `Chunked`:** Allocate an **empty** scratch file directly without cloning or copying the old bytes!
- **Data CoW (`ensure_writable_file(ino)`):**
  1. Acquire per-inode write lock (never hold mount-wide lock across I/O).
  2. If already `DirtyScratch` in `active`, return its `Arc<File>`.
  3. If `BaseBlob`: obtain pinned `CasFd` via `CasStore::ensure_blob(content_id)`, create `<scratch>/<mount>/<ino>-<gen>.cow`, call `ioctl(dst_fd, FICLONE, cas_fd.as_raw_fd())` (fallback to `copy_file_range` loop on `EOPNOTSUPP`/`EXDEV`), upgrade `InodeState.backing` in place to `DirtyScratch`.
  4. If `BaseInline`: write inline bytes straight to new scratch fd.
  5. If `Chunked`: **do NOT materialize the whole file!** Keep `FileBacking::Chunked` and copy up **only** the individual 4 MiB chunks touched by `write()` into `dirty_chunks[chunk_idx]` (via `FICLONE` from the chunk's `CasFd`, or zero-initialized if the base chunk is `Hash256::ZERO`). Reads loop across chunk boundaries until full `size` or EOF (never spurious short reads), returning zeros for `Hash256::ZERO` holes without invoking `ObjectFetcher`.
  6. **Orphan safety:** Only record `Present(ino)` in `active.entries` if `!inode.unlinked`; writing to an unlinked open fd mutates its `DirtyScratch` fd in place without ever resurrecting its removed dentry!

### 5.5 Namespace Mutations (`unlink`, `rmdir`, `mkdir`, `rename`)
- **`unlink` / `rmdir`:** Remove `(parent, name)` from `active` (inserting `Whiteout` if present in `frozen` or `base_shard`), mark `inode.unlinked = true`, bump `parent` mtime. `rmdir` checks merged emptiness across `active + frozen + base_shard` and returns `ENOTEMPTY` if non-empty. Scratch fd stays alive until `open_handles == 0 && nlookup == 0`.
- **`mkdir` over a previously deleted base dir:** Allocates a **fresh** synthetic `InodeId`, records `Present(new_ino)`, and inserts `new_ino` into `active.opaque_dirs` so old base children never reappear.
- **O(1) `rename(old_parent, old_name, new_parent, new_name)`:**
  - Executed atomically under mount write-lock (zero I/O under lock).
  - Full cycle check walking `parent_of` from `new_parent` to root (`ino = 1`).
  - Handles POSIX destination replacement (`EISDIR`/`ENOTDIR`/`ENOTEMPTY` checks, whiteout/unlink of replaced target).
  - Moves `src_ino` (whether `BaseDir`, `DirtyDir`, or file) in O(1): records `Whiteout` at `(old_parent, old_name)` if backed by lower layers, records `Present(src_ino)` (preserving `src_ino`'s `base_shard` and any dirty children!) at `(new_parent, new_name)`, updates `parent_of[src_ino]`, and bumps both parent mtimes. Zero subtree copy-up!

---

## 6. `SNAPSHOT`, `ADVANCE_BASE`, `CLONE`, and `SWAP_SUBTREE`

### 6.1 O(Changed Files) Snapshotting (`SNAPSHOT` → `ADVANCE_BASE`)

```mermaid
sequenceDiagram
    participant Caller as Agent Harness / CLI
    participant Mount as Mount State (RWLock)
    participant Mat as Async Snapshot Materializer
    participant CAS as Shared NVMe CAS

    Caller->>Mount: SNAPSHOT(mount_id, sync=true)
    Note over Mount: Phase 1 — Seal Barrier (< 1 ms on XFS/btrfs):<br/>Quiesce in-flight daemon writes,<br/>FICLONE dirty scratch fds -> private frozen clones,<br/>capture immutable FrozenLayer + attrs + parent_of,<br/>install fresh empty active layer (NO fsync under lock!)
    Mount-->>Caller: snapshot_job_id (sandbox resumes immediately!)
    Mount->>Mat: materialize(mount_id, base_epoch, frozen_gen, base_root, FrozenLayer)
    Mat->>CAS: fdatasync + publish frozen clones & dirty chunks via RENAME_NOREPLACE + dir fsync
    Mat->>CAS: Surgical Prolly path-copy of ONLY changed ancestor dirs -> new_base_root + RebasePlan
    Mat->>CAS: Write & fsync roots/<snap>.root
    Mat->>Mount: ADVANCE_BASE(RebasePlan)
    Note over Mount: Phase 3 — Atomic Rebase (< 1 ms):<br/>Verify (base_epoch, frozen_gen),<br/>update base_root + dir base_shards + promoted DirtyFile->BaseFile<br/>keeping identical InodeIds, drop frozen, preserve active
    Mat-->>Caller: SnapshotComplete(new_base_root)
```

**Invariants guaranteeing point-in-time consistency & stable `st_ino`:**
1. **No writes race the seal:** Because `DirtyFile` writes are daemon-managed over `FUSE-over-io_uring` (not kernel writable passthrough, Section 7.2), acquiring the seal barrier drains all in-flight writes. Every dirty file/chunk is cloned via `FICLONE` into a **private, never-exposed file** owned solely by `FrozenLayer`, while the live inode keeps its own scratch file for subsequent writes. (On ext4 without reflink, cloning falls back to `copy_file_range`—pause scales with dirty bytes, explicitly documented.)
2. **Durability order:** All `fdatasync`, BLAKE3 hashing, CAS `RENAME_NOREPLACE`, and directory `fsync`s happen **asynchronously outside the mount lock**. `SNAPSHOT` only returns `new_base_root` after blobs → chunks → bottom-up shards → `roots/<snap>.root` are all durable.
3. **Unreachable/unlinked files never resurrected:** Materialization verifies every modified entry is still reachable from root (`ino = 1`) in the sealed `FrozenLayer` (`!unlinked`).
4. **Atomic `ADVANCE_BASE(RebasePlan)`:** Under one mount write-lock, verify `(base_epoch, frozen_gen)` (stale completion is a no-op; failed materialization leaves `frozen` intact for retry), then:
   - Update `base_root = plan.new_base_root`, increment `base_epoch`.
   - For every path-copied directory in `plan.dir_rebases`: update `InodeState::Dir.base_shard` to the new shard ID.
   - For every promoted file in `plan.file_rebases`: if the inode was **not** re-dirtied in `active`, convert `DirtyScratch` → `BaseBlob` / `BaseInline` / updated `Chunked` **keeping the exact same `InodeId`** (live namespace, contents, and `st_ino` immediately before and after `ADVANCE_BASE` are 100% identical!).
   - Persist `plan.retained_bindings` in the instantiated `(parent, name) -> ino` index so subsequent lookups hit the exact same `InodeId`.
   - Drop `frozen` (freeing its private clone fds once any active readers release the `Arc`).

### 6.2 O(1) Sandbox Clone (`CLONE`)
`CLONE(root_shard_id, mount_path)` mounts `root_shard_id` with an empty `active` layer and a fresh scratch directory. Zero data or metadata is copied; the new mount immediately shares the host-wide Shard Cache and NVMe CAS page cache.

### 6.3 Atomic Subtree Swap (`SWAP_SUBTREE`)
`SWAP_SUBTREE(mount_id, rel_path, new_shard_id)` is defined cleanly as **atomic subtree replacement** (detaching any prior delta state under `rel_path` rather than attempting ambiguous delta preservation):
1. Resolve `(parent_ino, leaf_name)` for `rel_path` (faulting intermediate shards outside the write-lock, then revalidating under the write-lock).
2. Under mount write-lock:
   - Allocate a fresh `InodeId` for the new subtree root (`InodeState::Dir { base_shard: Some(new_shard_id) }`).
   - Set `active.entries[(parent_ino, leaf_name)] = SubtreeBind { ino: new_ino, shard_id: new_shard_id }`, detach the old subtree's `parent_of` link (its inodes remain alive only if `nlookup > 0 || open_handles > 0`, never reachable by future `SNAPSHOT`s!), and record `parent_of[new_ino] = (parent_ino, leaf_name)`.
   - Release mount write-lock **before** notifying the kernel.
3. Enqueue `notify_inval_entry(parent_ino, leaf_name)` on the non-blocking off-thread invalidation worker (never blocking a lock holder on kernel `i_rwsem`). Swappable mount/bind points use `entry_timeout = 0` so post-swap path walks immediately observe the new subtree.

---

## 7. Linux FUSE Frontend & Phase 0 Fast-Path Policy (`merklefs-fuse`)

### 7.1 Thin `libfuse 3.18+` Low-Level Bindings + Off-Ring Async Pool
Phase 0 proved that combining **FUSE-over-`io_uring`** + **`FUSE_PASSTHROUGH`** is essential (`libfuse 3.18+` supports both; current Rust `fuser` does not yet implement `FUSE-over-io_uring`):
- **Independent capability probing at mount:**
  - Enable `-o io_uring,io_uring_q_depth=64` when `/sys/module/fuse/parameters/enable_uring` is enabled and `libfuse3` has `HAVE_URING`.
  - Negotiate `FUSE_CAP_PASSTHROUGH` + `max_stack_depth = 1` in `FUSE_INIT`, **never** negotiating `FUSE_CAP_WRITEBACK_CACHE` (which silently disables passthrough in Linux) and **never** combining `FOPEN_KEEP_CACHE` with `FOPEN_PASSTHROUGH`.
  - Probe an actual `fuse_passthrough_open` on a dummy CAS file at mount time (catching `-ELOOP` if CAS sits on overlayfs) and fall back cleanly to `FUSE-over-io_uring` / classic `/dev/fuse` if unavailable.
- **Never block `io_uring` ring threads:** Because `libfuse` runs one `io_uring` worker thread per CPU core, any slow operation (remote `ObjectFetcher` fault, `copy_file_range`, chunk materialization, or single-flight wait) is dispatched to a bounded async worker pool and replies via deferred `fuse_reply_*`, keeping ring threads 100% responsive for cache hits, `FORGET`, and `INTERRUPT`.
- **Off-thread invalidation queue:** `notify_inval_entry` / `notify_inval_inode` are enqueued onto a dedicated worker thread and **never** waited on while holding any mount or inode lock.
- **Explicit `EOPNOTSUPP` (never `ENOSYS`):** Unsupported ops (`link`, `mknod`, `setxattr`, `getxattr`, `listxattr`, `removexattr`, `flock` on passthrough files) return `EOPNOTSUPP`.

### 7.2 Kernel-Compliant Per-Inode I/O Mode State Machine & Hybrid Routing
Linux (`fs/fuse/iomode.c`) strictly enforces per-inode I/O modes—mixing incompatible `FOPEN_PASSTHROUGH` vs. cached opens, or switching backing IDs while any passthrough handle/mmap is still open on an inode, causes the kernel to fail `open()` with **`EIO`**.

`merklefs-fuse` therefore owns a **per-connection, per-inode `FuseIoMode` table** (strictly outside `merklefs-delta`) plus an **LRU-bounded, refcounted `BackingIdCache`** (`max_backing_ids`, default `4,096` per mount):

```rust
struct BackingEntry {
    backing_id: i32,
    _cas_fd: CasFd,          // keeps CAS inode pinned while registered
    open_count: u32,         // active kernel opens using this backing_id
    inflight_replies: u32,   // OPEN replies sent/in-flight not yet RELEASEd or failed
}
```
A `backing_id` is **only** closed via `fuse_passthrough_close` when `open_count == 0 && inflight_replies == 0`—eliminating IDR reuse / cross-file disclosure races and preventing unbounded kernel `struct file` exhaustion during 17M-file walks!

#### Routing Policy (Phase 0 Hybrid Fast Path + Zero `EIO` + Coherent `SNAPSHOT`)

| Mount / File Case | `open()` Reply | Data Path | Why |
|---|---|---|---|
| **Inline tiny RO file (`≤ 4 KiB`)** | Standard daemon open (no passthrough) | Served from pinned `Arc<ValidatedShard>` over `io_uring` | Zero CAS `open()`, zero `BACKING_OPEN` ioctl on W3 |
| **Small CAS RO file (`4 KiB < size ≤ 16 KiB`)** | Standard daemon open (no passthrough) | Served via `CasFd` over `FUSE-over-io_uring` | Avoids the 6.4% per-open `BACKING_OPEN` penalty measured in Phase 0 |
| **Medium/Large CAS RO file (`> 16 KiB`)** | Register/reuse `BackingEntry` (`open_count` + `inflight_replies` pinned), reply `FOPEN_PASSTHROUGH` | **100% in-kernel direct read/mmap** on shared CAS page cache | Matches Native (`93–100%` IOPS, `27.4 ms/GiB` direct, shared host page cache) |
| **Writable open (`O_WRONLY`/`O_RDWR`/`O_TRUNC`) on `BaseFile` when `open_count == 0`** | `ensure_writable_file(ino)` → close idle CAS `backing_id` → reply daemon-managed open (no writable passthrough) | **Daemon-managed `FUSE-over-io_uring`** against `DirtyScratch` fd (`fstat` on `getattr`, `attr_timeout = 0`) | Guarantees **100% point-in-time `SNAPSHOT`**, coherent `fstat` size/mtime, and zero writable passthrough race! |
| **Writable open while RO passthrough handle is still open (`open_count > 0`)** | `ensure_writable_file(ino)` → reply `FOPEN_PASSTHROUGH \| FOPEN_DIRECT_IO` with the **existing** CAS `backing_id` (valid per `fs/fuse/iomode.c`!) | Writer's `read`/`write` route through daemon to `DirtyScratch` (**zero `EIO`!**); once RO handles drain to `0`, inode switches cleanly to daemon-managed mode | Avoids kernel `EIO` on concurrent reader+writer; documents overlayfs-like rule that pre-existing RO fds see immutable base bytes until closed (`--strict-posix` flag disables passthrough on `--rw` mounts for strict cross-fd POSIX coherence) |
| **Chunked huge file (`FLAG_CHUNKED`)** | Standard daemon open (no passthrough) | Range reads/writes over `FUSE-over-io_uring` faulting/copying only touched 4 MiB chunks | Zero full-file hydration stall on 500 GB sparse files |

---

## 8. Daemon & Authenticated Control Plane (`merklefsd`, `merklefs`)

`merklefsd` runs as a single host daemon managing 1..N mounts over a shared `CasStore` and `ShardCache`, exposing newline-delimited JSON-RPC over `--sock /run/merklefs.sock`:
- **Security:** Socket created `0600` (owned by root or dedicated `merklefs` service group). Every connection is authenticated via `SO_PEERCRED` (UID/GID check). For `ingest-dir`, the `merklefs` CLI opens the source directory under the **caller's own privileges** and passes the `O_DIRECTORY` fd over **`SCM_RIGHTS`**—so `merklefsd` never opens arbitrary host paths (e.g., `/etc/shadow`) on behalf of another user!

| Command | Parameters | Behavior |
|---|---|---|
| `merklefs ingest-dir <src_dir>` | (passes dirfd via `SCM_RIGHTS`) | Compiles a local directory tree using frozen v1 constants (`4 KiB` inline, `16 MiB` chunk threshold, Prolly splitting) into CAS and prints `root_shard_id` |
| `merklefs mount <root_shard_id> <mnt>` | `--ro` / `--rw` (default `--rw`), `--strict-posix`, `--name <id>` | Mounts a sandbox workspace (returns `mount_id`) |
| `merklefs unmount <mount_id>` | | Unmounts cleanly and removes ephemeral scratch dir |
| `merklefs snapshot <mount_id>` | `--sync` (default true) | Seals `active` → immutable `FrozenLayer`, materializes durable `new_root_shard_id`, atomically commits `ADVANCE_BASE`, prints `new_root_shard_id` + seal/materialize timings |
| `merklefs clone <root_shard_id> <mnt>` | `--ro` / `--rw` | O(1) mount of a snapshot checkpoint |
| `merklefs swap-subtree <mount_id> <path> <shard_id>` | | Atomically replaces subtree at `<path>` with surgical off-thread dcache invalidation |
| `merklefs prehydrate <shard_id>` | `--depth <n>` | Warms shared Shard Cache and CAS via low-priority background pool |
| `merklefs stats` | `[mount_id]` | Prints shard cache hit/miss, CAS size/pins, active mounts, passthrough vs. `io_uring` open counts, `backing_id` cache stats, CoW reflink counts |

---

## 9. Verification, Release Gates & Benchmark Plan

### Mandatory Correctness & Release-Gate Tests
1. **`merklefs-format` unit + property tests:** Roundtrip serialization for empty, small, inline (`≤ 4 KiB`), symlink, raw non-UTF-8 byte filenames, chunked (`> 16 MiB` with sparse `ZERO` holes), and 50,000-entry multi-level Prolly directories; verify identical `root_shard_id` across different edit histories; negative lookup sorting *before* the first Prolly key (`idx == 0`); negative validator tests for every rule (bad magic, BLAKE3 mismatch, CRC mismatch, unsorted/duplicate keys, `..`/`/` injection, `checked_add` overflow, `> MAX_SHARD_BYTES`, illegal flag/kind combos, mismatched child bounds).
2. **`merklefs-cas` concurrency & crash tests:** 64 concurrent threads faulting the same missing shard/blob invoke `ObjectFetcher` exactly **once**; leader cancellation/panic wakes all waiters cleanly without caching errors; `RENAME_NOREPLACE` + impostor detection + startup `tmp/` cleanup; GC never evicts local-only or pinned objects.
3. **`merklefs-delta` & `merklefs-fs` differential model tests:** Randomized operation sequences (`create`, `write`, `O_TRUNC`, `chmod`/`utimens`, `unlink` while open + name recreation, `mkdir` over deleted base dir, `rmdir` non-empty check, `rename` of base dir into descendant cycle check + destination replacement, `SNAPSHOT` + `ADVANCE_BASE` under concurrent lookups/writes/renames, `SWAP_SUBTREE`, chunked partial writes) verified against a reference model asserting identical namespace, contents, and **`st_ino` preservation before and after `ADVANCE_BASE`**.
4. **Live Linux 6.18 FUSE release-gate tests (WSL2):**
   - Held RO passthrough fd + concurrent `O_RDWR` open & write (assert **zero `EIO`**, proper CoW, coherent writer view, clean drain to daemon-managed mode).
   - Held `mmap` outliving `close()`.
   - Open-unlinked file whose name is recreated and written.
   - `readdir` pagination under concurrent `create`/`unlink`/`rm -rf` (zero infinite loops, zero `ENOTEMPTY`).
   - `SNAPSHOT` + `ADVANCE_BASE` racing active writes and cross-directory renames (live view & `st_ino` invariant).
   - `CLONE` isolation and `SWAP_SUBTREE` live visibility.

### Performance Acceptance Targets (WSL2 Linux 6.18)
Compare `merklefsd` directly against the Phase 0 baselines (`results/wsl2-ram/summary.csv`)—keeping RO passthrough reads and coherent RW writes separately benchmarked:
- **W1 (4 KiB randread) & W2 (1 MiB seqread) on hydrated base files (`> 16 KiB`):** Within **≥ 90% of Native** via `FUSE_PASSTHROUGH`.
- **W3 (10,000 × 8 KiB small-file storm) + W3-inline (10,000 × 2 KiB files):** Match or beat Phase 0 `fuse-uring` (`≥ 82k files/s`) on 8 KiB CAS files, and measure the speedup on `≤ 4 KiB` inline shard files.
- **Writable CoW baseline:** Measure `O_RDWR` + `SNAPSHOT` throughput separately so Phase 1 establishes a real writable-mount baseline.
- **`SNAPSHOT` latency:** Seal pause **`< 1 ms`** on XFS/btrfs (`FICLONE`); end-to-end `SNAPSHOT` of 10 modified files inside a **100,000-file tree** in **`< 20 ms`**.
- **Multi-mount `CLONE`:** Mounting **50 sandboxes** of the same 100,000-file root shares 1 Shard Cache copy and completes in `< 50 ms` per mount.

---

## 10. Implementation Milestones

| Milestone | Crate(s) | Deliverable |
|---|---|---|
| **1.1** | `merklefs-format` | Frozen `DirShard`, multi-level Prolly builder & safe lookup, `ExtentShard`, strict zero-copy validator with mandatory BLAKE3, property & negative tests |
| **1.2** | `merklefs-cas` | Shared NVMe CAS, streaming BLAKE3, crash-safe `RENAME_NOREPLACE` + dir `fsync`, sharded LRU cache, detached single-flight `ObjectFetcher` returning pinned `CasFd`, GC/pin rules, `Prehydrator` |
| **1.3** | `merklefs-delta`, `merklefs-fs` | Separated dentry/inode tables, deterministic base IDs, chunk-delta CoW, `FICLONE`/metadata-only/`O_TRUNC` fast paths, immutable `FrozenLayer` + `RebasePlan` `ADVANCE_BASE`, `SWAP_SUBTREE`, streaming `opendir` merge, local-dir ingester, differential test suite |
| **1.4** | `merklefs-fuse` | Thin safe `libfuse 3.18+` low-level bindings (`io_uring` + off-ring worker pool), kernel-compliant `FuseIoMode` state machine + refcounted LRU `BackingIdCache`, off-thread invalidator, WSL2 FUSE release-gate tests |
| **1.5** | `merklefs-cli` (`merklefsd`, `merklefs`) | Multi-mount daemon with `SO_PEERCRED` + `SCM_RIGHTS` control plane, end-to-end W1/W2/W3/W3-inline + writable + `SNAPSHOT` + 50-mount `CLONE` benchmarks recorded in `docs/phase1-results.md` |
