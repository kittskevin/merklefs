# Design Doc: Shard-Addressed Merkle Virtual Filesystem (`merklefs`)

**Author:** Kevin Kitts  
**Status:** Draft / Architecture Proposal  
**Date:** 2026-11-25  

---

## 1. Problem & Motivation

Modern AI agent sandboxes, large monorepos, and multi-hundred-GB build-artifact trees expose an awkward gap in existing Linux virtual filesystems:

| Existing Approach | What It Nails | Where It Breaks Down |
|---|---|---|
| **EROFS / SquashFS / `composefs`** | 100% in-kernel metadata & data speed; shared page cache across 1,000+ containers; EROFS + `fscache` / `ublk` supports lazy paging. | Offsets and inode numbers are baked into **one monolithic immutable image**. Hard to dynamically stitch independent subtrees (nested artifact manifests, multiple repos) or modify namespaces on the fly. |
| **FUSE** *(classic, `io_uring`, Passthrough)* | Fully dynamic namespaces; safe userspace iteration; `FUSE_PASSTHROUGH` makes reads/writes native speed. | Every `open()`/`close()` and cold `readdir()` still crosses to userspace; `backing_id` tracking adds per-mount overhead; metadata memory isn't natively shared across 1,000 mounts. |
| **OverlayFS over FUSE** | Writable layer on top of lazy lowerdir. | Mutating `upperdir` directly for live prehydration is **undefined behavior** in Linux. Triggering legal copy-up through `/merged` double-copies bytes through FUSE (no reflink) and **pollutes `upperdir` dirty-file tracking** with read-only prehydrated files. |

**What we actually want** for ephemeral agent sandboxes, monorepo checkouts, and large artifact trees is a single architecture that gives:
1. **In-kernel fast paths** for cached metadata (`lookup`, `stat`, `readdir`, `open`) and data (`read`, `write`, `mmap`), shared across all sandboxes on a host.
2. **Composable, independently addressed subtrees** so repos, commits, and nested artifact manifests can be attached or swapped on the fly without rebaking a monolithic image.
3. **Format agnosticism** — one kernel mechanism that works for Git trees, build-artifact manifests, and OCI container images alike.
4. **An in-driver Copy-on-Write (CoW) delta map** that keeps dirty edits cleanly separated from read-only prehydrated data and enables **O(changed files) snapshots** (e.g., per agent turn or checkpoint) and **O(1) sandbox clones**.

---

## 2. Goals & Non-Goals

### Goals
- **Narrow-waist format-agnostic ABI:** Kernel only understands canonical binary directory shards and content-addressed blobs; userspace adapters translate Git, artifact manifests, OCI images, etc.
- **Lazy faulting of both metadata shards and data blobs** over an `io_uring`-based fault channel.
- **Shared read-only state across mounts:** Immutable metadata shards and local CAS data blobs share one kernel memory/page-cache footprint across all sandboxes on a host.
- **In-driver CoW delta map:** Per-mount writable layer with O(1) reflinks on write, stable inode numbers across copy-up, and instant snapshot sealing.
- **Atomic subtree swap:** Mount/attach/switch a subtree (`path -> shard_id`) live with surgical dcache invalidation.
- **Clean live prehydration:** Background workers warm the shared shard cache and CAS without touching mount state or polluting dirty tracking.

### Non-Goals
- Multi-host distributed POSIX locking or concurrent shared writes across hosts (e.g., Lustre LDLM / CephFS). Cross-host sharing happens via **immutable snapshots** (`root_shard_id`).
- Storing cloud credentials, HTTP clients, or format parsers (Git packfiles, JSON, tar) in the kernel.

---

## 3. High-Level Architecture

```mermaid
flowchart TB
    subgraph Sandboxes["Agent Sandboxes / Containers (1..N mounts)"]
        M1["Mount 1 (root_A + Delta Map 1)"]
        M2["Mount 2 (root_A + Delta Map 2)"]
        M3["Mount 3 (root_B + Delta Map 3)"]
    end

    subgraph Kernel["Kernel Driver (merklefs)"]
        VFS["VFS Ops: lookup / readdir / open / write"]
        DM["Per-Mount CoW Delta Map & Subtree Table"]
        SC["Host-Wide Shared Immutable Shard Cache (shard_id -> binary page)"]
        FC["io_uring Fault Channel (FAULT_SHARD / FAULT_BLOB)"]
        VFS --> DM
        DM -->|"miss / fallthrough"| SC
        SC -->|"shard miss"| FC
    end

    subgraph LocalNVMe["Local NVMe (XFS / btrfs with reflink + fs-verity)"]
        CAS["Shared Read-Only CAS (content_id -> immutable file)"]
        SCRATCH["Per-Mount Scratch Dirs (CoW dirty files)"]
    end

    subgraph Userspace["Userspace Daemon (Rust)"]
        AD["Format Adapters (Git · Artifact Manifests · OCI)"]
        PRE["Background Prehydrator (profile/access-pattern prefetch)"]
        NET["Regional Cache-Aside / Object Storage / Git Server"]
        AD --> NET
        PRE --> NET
    end

    M1 & M2 & M3 --> VFS
    VFS -->|"RO direct backing"| CAS
    DM -->|"CoW reflink / write"| SCRATCH
    FC <-->|"COMMIT_AND_FETCH rings"| AD
    AD -->|"populate canonical shards & CAS"| CAS
    PRE -->|"warm shards & CAS (no mount mutation)"| CAS
```

### Separation of Responsibilities
- **Kernel driver (`merklefs`):** Walks canonical binary directory shards, checks per-mount delta maps, routes RO file opens directly to immutable local CAS files (zero per-open userspace hop once cached), performs CoW reflink into per-mount scratch on write, and faults missing shards/blobs via `io_uring`.
- **Userspace daemon (Rust):** Implements all format-specific adapters (Git, sharded artifact manifests, OCI images), compiles remote metadata into canonical binary shards on miss, manages the local NVMe CAS + regional cache-aside + eviction, runs background prehydration, and seals snapshots into new Merkle roots.

---

## 4. Format-Agnostic Narrow Waist (Data Model)

To avoid locking the kernel to Git, OCI, or any specific artifact-store manifest format, the kernel exposes **two minimal primitives**:

### 4.1 Canonical Directory Shard (`shard_id`)
Every directory (or directory slice) is addressed by a 256-bit content hash (`shard_id`, e.g., BLAKE3) and compiled by userspace into a fixed, flat binary layout (inspired by EROFS compact directory blocks):

```text
+---------------------------------------------------------------+
| ShardHeader (64 B): magic, version, flags, entry_count,       |
|                     prefix_table_off, string_pool_off, crc32  |
+---------------------------------------------------------------+
| ShardEntry[0 .. entry_count-1]  (sorted lexicographically     |
|   by name for O(log N) in-kernel binary search)               |
|   - name_off: u32, name_len: u16, kind: u8, flags: u8         |
|   - mode: u32, size: u64, mtime_ns: i64                       |
|   - target_id: [u8; 32]  (child shard_id | blob content_id    |
|                           | chunk_table shard_id)             |
+---------------------------------------------------------------+
| String Pool (UTF-8 filenames + inline symlink targets)        |
+---------------------------------------------------------------+
```

- **Large directories (100K+ entries):** Split into a shallow fixed-depth **radix/B-tree of sub-shards** (each ≤ 64–256 KiB) so looking up one file in a huge directory faults only O(1) pages instead of megabytes.
- **Format adapters stay 100% in userspace:**
  - *Git adapter:* Parses a Git tree object → emits a `CanonicalShard`.
  - *Artifact manifest adapter:* Parses a sharded build/package manifest page → emits the exact same `CanonicalShard`.
  - *OCI adapter:* Flattens/indexes container image layer metadata → emits the exact same `CanonicalShard`.

### 4.2 Content Blobs (`content_id`) & Large Sparse Files
- **Small/medium files (default, e.g. ≤ 16 MiB — source files, agent context):** `target_id` is a `content_id` mapped directly to an immutable file in the shared local NVMe CAS (verified by `fs-verity` / content hash). Once present in CAS, the kernel opens/maps it directly—sharing the Linux page cache across every sandbox on the host.
- **Huge / partial-read files (e.g., 500 GB DB backups, multi-GB model weights):** Entry sets `FLAG_CHUNKED`, and `target_id` points to a canonical **Extent/Chunk Table Shard** mapping fixed-size ranges (e.g., 4 MiB chunks) to chunk `content_id`s. Reads fault only the touched chunks instead of stalling `open()` on full-file hydration.

### 4.3 Inode Numbering (Avoiding EROFS's Monolithic-Image Constraint)
Because independent shards compose dynamically and can be swapped at runtime, inode numbers cannot be statically baked across a whole image:
- Each mount assigns a local 64-bit `ino` on first instantiation of a `(parent_ino, name)` / `dentry` (like FUSE/NFS), or uses `(mount_shard_slot_id << 32) | entry_idx` for read-only entries and a dedicated high-bit range for newly created files.
- **Crucial invariant:** When a read-only file undergoes CoW into the delta map, its **`st_ino` stays identical**—preventing breakage in build systems (`make`, `cargo`, `MSBuild`) and Git stat caches.

---

## 5. In-Driver CoW Delta Map & Write Path

Each mount owns a lightweight mutable **Delta Map** (and a private scratch directory on the same XFS/btrfs NVMe filesystem as the shared CAS).

### 5.1 Delta Entry States
Keyed by `(parent_ino, name)` (plus an `ino -> delta_inode` table for open/unlinked files):
- **`DIRTY_FILE(scratch_fd, ino, attrs)`** — created or copied-up writable file
- **`DIRTY_DIR(ino, attrs, opaque: bool)`** — newly created dir, or dir replacing a deleted base dir (`opaque = true` hides base entries)
- **`WHITEOUT`** — hides an entry that exists in the immutable base shard
- **`SUBTREE_BIND(shard_id)`** — dynamically attached/swapped subtree root (Section 6.2)

### 5.2 VFS Resolution Order
- **`lookup(parent, name)`:**
  1. Check Delta Map for `(parent, name)`:
     - `WHITEOUT` → return `-ENOENT`
     - `DIRTY_FILE` / `DIRTY_DIR` → return delta inode
     - `SUBTREE_BIND(S)` → resolve root of shard `S`
  2. If `parent` is `opaque`, stop (`-ENOENT`).
  3. Otherwise, binary-search `parent`'s immutable base shard (faulting the shard via `io_uring` if not in the host-wide Shard Cache).
- **`readdir(dir)`:** Stream merged view of base shard entries (unless `opaque`) minus `WHITEOUT`s plus Delta additions.
- **First write / `O_WRONLY` / `O_RDWR` / `truncate` / `chmod` on a RO base file (Copy-on-Write):**
  1. Ensure the base blob is hydrated in the local NVMe CAS (fault if needed).
  2. Allocate a file in the mount's scratch dir and issue an **O(1) `FICLONE` reflink** from the CAS file (falls back to copy if underlying FS lacks reflink).
  3. Attach `scratch_fd` to the existing `ino` in the Delta Map; all subsequent `read`/`write`/`mmap`/`fsync` go straight to `scratch_fd` at native NVMe speed.
- **Directory `rename()`:**
  - Inside dirty subtrees: normal delta pointer move.
  - Renaming an immutable base directory: record a `WHITEOUT` at the source and a `SUBTREE_BIND(old_shard_id)` (plus any dirty children) at the destination—**O(1) directory rename** without copying up the whole subtree!

---

## 6. Instant Snapshotting, Cloning & Atomic Subtree Swap

### 6.1 O(Changed Files) Snapshotting (e.g., Per Agent Turn / Checkpoint)
Goal: Capture a durable, portable checkpoint of a 17M-file workspace where the agent modified 5 files in **milliseconds**.

1. **Swap active delta (near-zero pause):** Userspace calls `ioctl(MERKLEFS_IOC_SNAPSHOT)`. Under a brief per-mount freeze/lock (flushing dirty pages on open scratch fds if crash-consistent snapshot requested), the kernel **seals** the current Delta Map as read-only (`frozen_delta`) and installs a fresh empty `active_delta` layered above it. Sandbox execution resumes immediately.
2. **Materialize new Merkle root in userspace (async):**
   - Daemon reads the small list of entries in `frozen_delta` (e.g., 5 modified files + 1 whiteout).
   - Promotes modified scratch files into the shared CAS (content-hashed, deduplicated—via reflink/rename, zero data copy!) and asynchronously uploads new blobs to regional cache / object storage.
   - **Path-copies** only the ancestor directory shards from the 5 changed paths up to a new `root_shard_id_N+1` (creating ~10 tiny shards instead of rebaking 17M entries).
3. **Commit base advancement:** Daemon calls `ioctl(MERKLEFS_IOC_ADVANCE_BASE, root_shard_id_N+1)`, replacing the mount's base root + dropping `frozen_delta` atomically while preserving `active_delta`.
4. **Instant Clone / Fork (O(1)):** Spawning 10 parallel subagent sandboxes from a checkpoint simply mounts `root_shard_id_N+1` with empty Delta Maps—**zero data copied**, shared shard cache, shared page cache, restorable on any host.

### 6.2 Atomic Subtree Swap (`SWAP_SUBTREE`)
Used for attaching repos to sandboxes dynamically, switching Git commits, or mounting nested artifact manifests:
- Userspace calls `ioctl(MERKLEFS_IOC_SWAP_SUBTREE, { path, new_shard_id, drop_delta_under_path })`.
- Kernel updates the `SUBTREE_BIND` entry at `path` and calls **surgical dcache invalidation** (`shrink_dcache_parent` / `d_invalidate`) only for dentries under `path`—leaving the rest of the mount's dcache hot.

---

## 7. On-Demand Faulting & Safe Live Prehydration

### 7.1 `io_uring` Fault Channel
Modeled on `ublk` and FUSE-over-`io_uring`:
- Per-CPU `io_uring` rings using `COMMIT_AND_FETCH` commands so the daemon handles faults with minimal syscalls and zero global queue lock.
- Only **two fault opcodes**:
  - `FAULT_SHARD(shard_id)` → daemon compiles/fetches canonical shard page into registered buffer / shard cache.
  - `FAULT_BLOB(content_id, offset, len)` → daemon stages blob (or chunk) into local NVMe CAS and replies with CAS path/fd.
- **Request coalescing (stampede protection):** If 50 sandboxes simultaneously fault the same `shard_id` or `content_id`, the kernel/daemon coalesces them into **one** backend fetch.

### 7.2 Live Prehydration (Zero OverlayFS UB)
Because read-only shards and CAS blobs live **outside** any mount's Delta Map:
- A background prehydrator (driven by per-profile access patterns, build graphs, or agent workspace heuristics) proactively pulls predicted shards into the shared Shard Cache and blobs into the shared local NVMe CAS (optionally warming RAM via `POSIX_FADV_WILLNEED`).
- **Properties:**
  - Zero undefined behavior (no mount mutations behind the kernel's back).
  - Zero duplicate disk/RAM copies across sandboxes.
  - Zero pollution of the CoW Delta Map (dirty-edit tracking stays 100% pure).

---

## 8. Security, Validation & Failure Modes

- **Kernel safety against corrupt/malicious shards:** Every canonical shard page is strictly validated on load into the Shard Cache: magic/CRC check, `entry_count` bounds, strict lexicographical sort order, all string offsets within page bounds, and maximum tree depth (preventing symlink/shard cycles).
- **Daemon crash & live upgrade:** Modeled on `ublk`'s `UBLK_F_USER_RECOVERY`—if the userspace daemon crashes or upgrades, already-cached shards and CAS files continue serving uninterrupted, while new misses block cleanly (up to a configurable timeout) until the daemon reattaches to the fault rings.
- **Multi-tenant sandbox isolation:**
  - Shared CAS files are immutable (`fs-verity` / read-only bind) and never opened writable by any sandbox.
  - Per-sandbox scratch directories enforce disk quotas (XFS project quotas / btrfs subvolume quotas) to prevent noisy-neighbor disk exhaustion.

---

## 9. Phased Delivery Strategy (Measure Before Kernel Code)

Writing and maintaining a custom Linux kernel module carries high engineering and operational blast-radius cost (a kernel bug panics the host). Therefore, prove each layer empirically before moving down the stack:

1. **Phase 0 — Empirical Baseline (`fuse-fastpath-bench`) — *Completed* (see [`docs/phase0-results.md`](phase0-results.md)):**  
   Benchmarked Native `ext4` vs. Classic `/dev/fuse` vs. FUSE-over-`io_uring` vs. `FUSE_PASSTHROUGH` vs. `io_uring + Passthrough` vs. Mini-USRBIO on Linux 6.18.58.1 (`libfuse 3.18.3`).
   - **Data path is solved in userspace:** `FUSE_PASSTHROUGH` + `io_uring` hits **93–100% of native IOPS/bandwidth** (`615k` vs. `659k` 4K IOPS, `11.4` vs. `10.4 GiB/s` direct) with **0% spinlock contention** (vs. `31.7%` CPU lost to `__pv_queued_spin_lock_slowpath` on classic `/dev/fuse`).
   - **Small-file `open()` storm is the real remaining gap:** On W3 (10,000 × 8 KiB open+read+close), `FUSE_PASSTHROUGH` drops to `40.4k files/s` (**7.8× slower than native** `314.2k`), while `FUSE-over-io_uring` reaches `82.8k files/s` (**2.6× faster than classic, 4.8× less CPU**, but still **3.8× behind native**). For single-read 8 KiB files, per-open `BACKING_OPEN`/`CLOSE` ioctl setup costs ~6% *more* than serving the payload directly over `io_uring`.
2. **Phase 1 — Userspace Reference Implementation (Rust, evolving `projgit`):**  
   Implement the **exact** canonical shard format, pluggable adapters (Git + S3/object-store artifact manifests), shared NVMe CAS, in-daemon CoW Delta Map (with `FICLONE` reflinks), and `SNAPSHOT` / `SWAP_SUBTREE` control API in safe Rust—using the **Phase 0 hybrid fast-path rule**:
   - Run the daemon over **FUSE-over-`io_uring`** so metadata and `open()`/`release()` scale across CPUs with low CPU overhead.
   - Attach **`FUSE_PASSTHROUGH`** selectively for larger hydrated CAS blobs (e.g., `> 16–32 KiB`) or with cached per-inode `backing_id` reuse—serving one-shot tiny files (`≤ 16 KiB`) directly over `io_uring` (or inline in shards) to avoid the per-open passthrough setup tax.
3. **Phase 2 — In-Kernel Fast Path (gated on Phase 1 workload profiles):**  
   Do not write kernel code unless real agent workloads (`rg`, `git status`, builds) against the Phase 1 daemon prove that the remaining **3.8× W3 small-file open gap** or cross-mount metadata RAM duplication across hundreds of sandboxes is an end-to-end bottleneck:
   - **Option 2a (Preferred if upstream/fleet supports it):** **FUSE-BPF** — keep the Phase 1 FUSE daemon, push canonical shard lookup + CAS passthrough open into a verified eBPF program in-kernel (zero kernel-panic blast radius).
   - **Option 2b (Controlled hyperscaler fleet):** Standalone minimal `merklefs` Linux kernel module implementing Sections 4–7.

---

## 10. Open Questions

1. **Snapshot consistency with active `mmap(MAP_SHARED)` writers:** How should `MERKLEFS_IOC_SNAPSHOT` handle a process holding a writable `mmap` during a turn boundary (brief `freeze_super`-style page-fault write-protect vs. explicit agent-harness quiesce)?
2. **Hard links across base and delta:** If a base shard contains hard links (same `content_id` or explicit link group), how should CoW copy-up preserve hard-link semantics without scanning the whole tree?
3. **CAS & Shard GC:** Reference counting vs. mark-and-sweep across active mounts, recent snapshots, and regional cache eviction policies (30-day LRU vs. disk high-water mark).
4. **Windows parity:** On Windows, can the same canonical shard format + userspace daemon drive **ProjFS** (once container-silo support lands in the minifilter) + **ReFS CoW** for cross-platform workspace-engine compatibility?
