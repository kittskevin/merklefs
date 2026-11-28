# `merklefs` High-Level Architecture

`merklefs` is a user-mode virtual filesystem built around a single architectural bet: **separate how source trees are authored (Git, local directories, container layers) from how sandboxes mount, mutate, snapshot, and search them.**

Instead of teaching the filesystem about Git packfiles or baking kernel modules before measuring bottlenecks, `merklefs` centers on a **frozen, content-addressed Merkle ABI**, a **modern Linux 6.14+ FUSE fast path**, an **in-daemon Copy-on-Write Delta Map**, and **native zero-hydration trigram search**.

---

## 1. End-to-End System Overview

![merklefs High-Level System Architecture](diagrams/architecture-overview.svg)

### Why Four Decoupled Layers?

1. **Format Adapters (Userspace, Zero Checkout):**
   - [`merklefs-git`](track3-git-adapter-design.md) reads bare Git packfiles and trees directly in the caller's process—with collision-checked SHA-1 verification and zero ambient Git config, hooks, or working-tree checkout. Unchanged directory subtrees are skipped across commits via a repo-scoped tree cache.
   - `ingest-dir` converts existing local directories into the exact same Merkle representation.
   - Future adapters (OCI image layers, build artifact manifests) plug into the same storage layer with zero changes to the FUSE daemon, CAS RPC, or search engine.

2. **Frozen Content-Addressed Storage Layer (Shared NVMe CAS):**
   - **Directory Shards:** Canonical, sorted binary Prolly tree nodes (domain-separated BLAKE3). Small files (`<= 4 KiB`) are stored inline inside the directory shard, avoiding extra blob opens on tiny source files.
   - **Extent Shards:** Large files (`> 16 MiB`) are split into `4 MiB` content-addressed chunks with sparse all-zero holes (`Hash256::ZERO`) so opening a multi-gigabyte file never stalls on full-file hydration.
   - **Content Blobs:** Immutable `0444` files published crash-safely via temp staging + `RENAME_NOREPLACE` + `fsync`, shared `1×` across every sandbox on the host.
   - **Sidecar Trigram Index:** Stored alongside the CAS keyed by `DirShard` root hash (never altering Merkle root hashes), enabling instant zero-hydration search across clones.

3. **VM & Cross-Host Trust Boundary (`merklefs-casd`):**
   - Sandboxes in microVMs or remote hosts fetch missing shards, blobs, and trigram indexes lazily over a binary streaming RPC (`Unix`, `TCP`, or `AF_VSOCK`)—avoiding `virtiofs` host-path exposure.
   - Server-side uploads enforce full transitive closure checks before publishing directory shards, principal-scoped compare-and-swap root pins, and read-only trigram index serving (untrusted guests cannot poison shared search indexes).

4. **Per-Sandbox FUSE Runtime (`merklefsd`):**
   - Serves unmodified POSIX workloads over Linux 6.14+ **FUSE-over-`io_uring`** (eliminating classic `/dev/fuse` global lock contention) and attaches **`FUSE_PASSTHROUGH`** selectively to cached read-only blobs so bulk reads run at near-native XFS speed with zero kernel code.
   - For high-latency remotes, an optional off-ring async fault pool isolates slow remote cache misses from concurrent local cached reads.

---

## 2. Copy-on-Write Delta Map, Non-Blocking Snapshots & Instant Clones

![Copy-on-Write Delta Map, 3-Phase Snapshots, Clones, and Subtree Swaps](diagrams/cow-snapshot-lifecycle.svg)

Every mounted sandbox shares the same immutable base tree and host-wide shard cache, while keeping its own lightweight **CoW Delta Map** in memory:

- **Zero-copy CoW (`FICLONE`):** The first write to an immutable base file clones its extents in O(1) on XFS/btrfs into per-mount scratch storage (falling back transparently to `copy_file_range` on ext4). Large chunked files copy-on-write per `4 MiB` chunk.
- **3-Phase Non-Blocking `SNAPSHOT`:**
  1. **Seal (`< 0.5 ms` write lock):** Atomically moves the `Active` delta into an immutable `Frozen` layer, reflinks dirty scratch file descriptors, and immediately releases the mount lock so writers keep running.
  2. **Async Materialize (zero mount locks):** Promotes only changed files into CAS (streaming BLAKE3 + durable `fsync`) and rebuilds only modified Prolly directory shards.
  3. **Atomic `ADVANCE_BASE` (`~0.1 ms`):** Swaps `base_root` to the new Merkle root, drops the `Frozen` layer, preserves live `st_ino` identities across open handles, and leaves any post-seal `Active` edits intact.
- **Instant `CLONE` & Live `SWAP_SUBTREE`:** Because base trees are immutable and shared, mounting 50 concurrent writable sandboxes takes `~17 ms/mount` at `< 1 MiB` daemon RAM each. Live `swap-subtree` atomically rebinds a directory (such as `vendor/` or `node_modules/`) to a new Merkle shard without copying a single file.

---

## 3. Zero-Hydration Code Search

![Zero-Hydration Code Search vs Naive POSIX Grep](diagrams/zero-hydration-search.svg)

On a lazy virtual filesystem, standard POSIX `grep` / `ripgrep` walks every file in the tree, triggering thousands of remote blob downloads just to find a handful of matches.

`merklefs` avoids this with a three-stage search pipeline:

1. **Sound Query Planner:** Compiles regex or fixed-string queries (sharing exact Unicode `-i` and CRLF multiline semantics with the verifier) into a boolean trigram plan that never drops valid matches.
2. **Verified Trigram Index:** Intersects delta-varint posting lists directly in memory (`0` file blobs fetched). Before any remote index is trusted to prune files, its document table is verified 1:1 against the Merkle `DirShard` tree metadata. Binary files (NUL in the first 8 KiB) are classified and skipped even when multi-MiB; oversized text files fall back cleanly.
3. **Lock-Free Delta Overlay & Merkle-Diff Reuse:** Captures a compact root-reachable overlay snapshot under a single brief read lock (handling in-place edits, creations, unlinks, directory renames, opaque `mkdir`, `SWAP_SUBTREE`, and active-over-frozen precedence). After a `SNAPSHOT` advances `base_root`, queries automatically run a metadata-only Merkle diff against the last indexed root—reusing the index with zero unchanged blobs fetched.

---

## Deep-Dive Specifications

- [Original Architecture & Phase 0–2 Strategy](design.md)
- [Unified Sandbox Storage Stack (CAS, `merklefs`, `ublk`, Runtimes)](sandbox-storage-stack.md)
- [Phase 0: FUSE Fast-Path Benchmarks & `perf` Analysis](phase0-results.md)
- [Phase 1: Userspace Core Spec](phase1-design.md) & [Live XFS / NVMe Results](phase1-results.md)
- [Track 1: Transport-Agnostic CAS RPC & Async Faulting](track1-cas-rpc-design.md)
- [Track 2: Content-Addressed Trigram Search (`merklefs grep` & `candidates`)](track2-trigram-index-design.md)
- [Track 3: Zero-Checkout Bare Git Adapter (`merklefs-git`)](track3-git-adapter-design.md)
