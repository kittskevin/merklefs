# `merklefs`: A Shard-Addressed Merkle Virtual Filesystem

[![CI](https://github.com/kittskevin/merklefs/actions/workflows/ci.yml/badge.svg)](https://github.com/kittskevin/merklefs/actions/workflows/ci.yml)
[![License: MIT](https://img.shields.io/badge/license-MIT-blue.svg)](LICENSE)
[![Rust](https://img.shields.io/badge/rust-12%20crates%20%7C%2030%20tests-orange.svg)](#9-design-docs--repository-layout)
[![Linux 6.14+](https://img.shields.io/badge/Linux-6.14%2B%20FUSE%20io__uring%20%2B%20Passthrough-brightgreen.svg)](#6-empirical-results-linux-618)

**`merklefs`** is a user-mode virtual filesystem that mounts immutable, content-addressed directory trees on demand over modern Linux FUSE (`io_uring` and `FUSE_PASSTHROUGH`), isolates writes in a copy-on-write delta map for instant snapshots and clones, and includes native trigram code search that skips untouched files completely.

Written in Rust across 12 modular crates, it is designed as a format-agnostic successor to [`ProjGit`](https://github.com/kittskevin/projgit) for ephemeral AI coding sandboxes, large monorepos, and multi-hundred-GB build-artifact trees—built around an empirical **"measure before writing kernel code"** strategy.

---

## 1. Problem & Motivation

Modern AI agent sandboxes, large monorepos, and multi-hundred-GB artifact trees expose an awkward gap across existing Linux virtual filesystems:

| Existing Approach | What It Nails | Where It Breaks Down |
|---|---|---|
| **EROFS / SquashFS / `composefs`** | In-kernel metadata & data speed; shared page cache across 1,000+ containers; lazy paging via `fscache`/`ublk`. | Offsets and inode numbers are baked into **one monolithic immutable image**. Hard to dynamically stitch independent subtrees or swap commits/dependencies on the fly. |
| **Classic FUSE** | Fully dynamic namespaces; safe userspace iteration. | Global `/dev/fuse` queue lock caps IOPS (~100k); every `read()`/`open()` crosses to userspace; naive `grep` over a lazy mount triggers mass remote downloads. |
| **OverlayFS over FUSE** | Writable layer on top of a lazy lowerdir. | Mutating `upperdir` directly for live prehydration is **undefined behavior** in Linux. Copy-up through `/merged` double-copies bytes through FUSE (no reflink) and pollutes dirty-file tracking. |
| **Git-Coupled VFS ([`ProjGit`](https://github.com/kittskevin/projgit))** | Virtualizes a Git working tree without full checkout. | Core filesystem is coupled to Git objects, packfiles, and index state; lacks non-blocking snapshots, multi-sandbox clones, VM-safe CAS RPC, and zero-hydration code search. |

**What we actually want** is a single architecture that provides:
1. **A format-agnostic narrow waist** — the filesystem core only understands canonical binary directory shards, chunked extents, and content-addressed blobs; Git (and future OCI/artifact formats) stay cleanly isolated in userspace adapters.
2. **Near-native cached reads without a kernel module** — using Linux 6.14+ **FUSE-over-`io_uring`** and selective **`FUSE_PASSTHROUGH`** onto a host-wide shared NVMe content-addressed store (CAS).
3. **An in-daemon Copy-on-Write (CoW) delta map** — isolating per-sandbox edits via `FICLONE` reflinks, giving `< 0.5 ms` snapshot pauses, instant multi-sandbox clones, live atomic subtree swaps, and clean background prehydration with zero OverlayFS UB.
4. **Zero-hydration code search** — content-addressed trigram indexes merged lock-free with live uncommitted edits so agents don't download tens of thousands of untouched files just to run `grep`.

---

## 2. High-Level Architecture

![merklefs High-Level Architecture](docs/diagrams/architecture-overview.svg)

### Separation of Responsibilities
- **Format Adapters (`merklefs-git`, `ingest-dir`):** Run in the caller's process (zero checkout, zero daemon privilege escalation). `merklefs-git` reads bare Git packfiles directly with collision-checked SHA-1 verification and reuses cached directory hashes across commits to skip untouched subtrees.
- **Frozen Content-Addressed Storage Layer (`merklefs-format`, `merklefs-cas`):** Stores immutable directory shards, chunked extent tables, read-only `0444` blobs, and optional sidecar trigram indexes under one shared NVMe CAS (published crash-safely via `RENAME_NOREPLACE` + `fsync` with GC pinning and sweep).
- **VM & Cross-Host Boundary (`merklefs-cas-rpc`, `merklefs-casd`):** Binary streaming RPC over Unix sockets, TCP, or `AF_VSOCK`—avoiding `virtiofs` host-path exposure. Supports lazy shard/blob/index fetching, server-side transitive closure validation on uploads, principal-scoped compare-and-swap root pins, and subtree-pruning delta pushes.
- **Per-Sandbox Runtime Daemon (`merklefs-fs`, `merklefs-fuse`, `merklefsd`):** Serves multiple concurrent sandboxes out of one shared shard cache (`< 1 MiB` daemon RAM per sandbox), routing cached read-only opens to `FUSE_PASSTHROUGH`, metadata to `FUSE-over-io_uring` (or an off-ring async fault pool for high-latency remotes), and writes to per-mount CoW scratch.

---

## 3. Format-Agnostic Narrow Waist (How Merkle Trees Are Used)

Every object in `merklefs` is addressed by a domain-separated BLAKE3 `Hash256` across three Merkle primitives (frozen v1 ABI, zero OS dependencies):

1. **Canonical Directory Shards (`DirShard` / Prolly Tree):**
   - Each directory is a sorted binary array of entries pointing to child blobs, extent shards, or subdirectory shards, with small files (`<= 4 KiB`) stored **inline** directly inside the shard (avoiding extra blob opens on tiny source files).
   - Large directories are automatically split by content-defined boundaries into a multi-level **Prolly tree** (shards `<= 256 KiB`), so inserting or editing 1 file inside a 50,000-file directory only rewrites 1–2 leaf shards + their parent path instead of re-hashing the whole directory like a monolithic Git tree.
2. **Content Blobs (`4 KiB – 16 MiB`) & Chunked Extent Shards (`> 16 MiB`):**
   - Files `<= 16 MiB` map to a single immutable CAS blob opened directly via `FUSE_PASSTHROUGH` (sharing the Linux page cache across every sandbox on the host).
   - Large files (`> 16 MiB`) use an `ExtentShard` listing `4 MiB` chunk hashes (with `Hash256::ZERO` for all-zero sparse holes), enabling partial lazy reads and per-chunk Copy-on-Write without stalling `open()` on full-file hydration.
3. **Sidecar Trigram Indexes (`TrigramShard`):**
   - Keyed by an immutable `DirShard` root hash (never altering Merkle root hashes), stored as content-addressed index blobs so clones inherit search indexes immediately.

---

## 4. In-Daemon CoW Delta Map, Snapshots, Clones & Subtree Swap

![Copy-on-Write Snapshot, Clone, and Subtree Swap](docs/diagrams/cow-snapshot-lifecycle.svg)

Each mounted sandbox keeps a lightweight in-memory **Delta Map** (`Active` → `Frozen` → `Immutable Base`) backed by a private scratch directory on the same XFS/btrfs filesystem as the shared CAS:

- **Zero-copy CoW (`FICLONE`) & stable `st_ino`:** First write to a read-only base file issues an O(1) `FICLONE` reflink into scratch (falling back to `copy_file_range` on ext4) while keeping the file's `st_ino` unchanged—preserving build-system and Git stat caches.
- **3-Phase Non-Blocking `SNAPSHOT`:**
  1. **Seal (`< 0.5 ms` write lock):** Freezes `Active` into `Frozen` and reflinks dirty scratch fds; sandbox writers resume immediately.
  2. **Async Materialize (zero mount locks):** Promotes only changed files into CAS (streaming BLAKE3 + durable `fsync`) and path-copies only modified Prolly directory shards into a new `root_shard_id`.
  3. **Atomic `ADVANCE_BASE` (`~0.1 ms`):** Swaps `base_root`, drops `Frozen`, preserves live `st_ino` identities, and keeps any post-seal `Active` edits intact.
- **Instant `CLONE` & Live `SWAP_SUBTREE`:** Cloning mounts the same immutable `root_shard_id` with a fresh empty Delta Map (`~17 ms/mount`, `< 1 MiB` RAM per sandbox). Live `swap-subtree` atomically rebinds a directory (such as `vendor/` or `node_modules/`) to a new Merkle shard and surgically invalidates its FUSE dentry without copying a single file.

---

## 5. Zero-Hydration Code Search (`merklefs grep` & `merklefs candidates`)

![Zero-Hydration Code Search vs Naive POSIX Grep](docs/diagrams/zero-hydration-search.svg)

On a lazy virtual filesystem, stock POSIX `grep` / `ripgrep` opens and reads every file in the tree, triggering thousands of remote blob downloads just to find a handful of matches.

`merklefs` solves this natively while staying 100% consistent with live uncommitted edits:
1. **Sound Query Planner:** Compiles regex or fixed-string queries (`-i`, `-F`, Unicode folds, CRLF/multiline) into a boolean trigram plan that guarantees zero false negatives.
2. **Anti-Poisoning Index Verification:** Remote trigram indexes are strictly read-only (`merklefs-casd` exposes no guest index write opcode), and before any index prunes files its `DocTable` is verified 1:1 against the Merkle `DirShard` tree metadata (`0` file blobs fetched). Multi-MiB binary files (NUL in first 8 KiB) are skipped; oversized text files fall back safely.
3. **Lock-Free Delta Overlay & Post-`SNAPSHOT` Merkle Diff:** A single brief read lock snapshots all root-reachable live edits, creates, unlinks, directory renames, opaque `mkdir`s, and `SWAP_SUBTREE` bindings. After a `SNAPSHOT` advances `base_root`, queries diff the new Merkle root against the last indexed root by comparing `DirShard` hashes—skipping every unchanged subtree and reusing the index with zero unchanged blobs fetched.
4. **POSIX Tool Interop:** Run `merklefs grep` directly, or pipe `merklefs candidates -0` straight into `ripgrep` (`xargs -0 rg`) to search only candidate files on the mount.

---

## 6. Empirical Results (Linux 6.18)

All benchmarks were run on AMD Ryzen 7 7800X3D (Linux `6.18.58`, `libfuse 3.18.3`, `liburing 2.9`). All **12 crates** compile with zero warnings and pass **30/30 tests**.

### Summary: What Phase 1 & Tracks 1–3 Measured

| Workload | Measured Result | Full Report |
|---|---|---|
| **16 MiB Bulk Read (`FUSE_PASSTHROUGH`)** | **763k** 4K IOPS (~96% of in-memory XFS), **11.4 GiB/s** direct sequential | [Phase 1 Results](docs/phase1-results.md) |
| **Chunked 64 MiB (`ExtentShard` + `io_uring`)** | **177k** 4K IOPS, **12.4 GiB/s** direct; 1-chunk CoW snapshot in `2.07 ms` (`0` byte copies) | [Phase 1 Results](docs/phase1-results.md) |
| **100K-File Durable Snapshot (`fsync`)** | **`< 0.5 ms`** writer pause (`0.24–0.34 ms` measured; XFS reflinks, `0` byte copies) | [Phase 1 Results](docs/phase1-results.md) |
| **50 Simultaneous Writable Clones** | **~17 ms / sandbox**, **`< 1 MiB`** daemon RAM per sandbox (`~774 KiB` measured) | [Phase 1 Results](docs/phase1-results.md) |
| **100K-File Cold Remote Code Search** | **0** blobs fetched on `candidates` (`< 1 ms` warm); **5 / 10,007** blobs on `grep` (`< 1 ms` warm) | [Track 2 Results](docs/track2-trigram-index-design.md) |
| **50K-File Bare Git Ingestion (Zero Checkout)** | **~60 ms** incremental commit (`10` changed files, `99/100` subtrees reused vs. `~2 s` `git checkout`) | [Track 3 Results](docs/track3-git-adapter-design.md) |
| **Remote Miss Fault Isolation** | `150 ms` remote blob miss leaves concurrent cached reads unblocked (`< 1 ms`) | [Track 1 Design](docs/track1-cas-rpc-design.md) |

### Phase 0: Why Userspace Won First (Measure Before Kernel Code)

Before writing any filesystem code, Phase 0 benchmarked Native `ext4` against Classic `/dev/fuse`, FUSE-over-`io_uring`, `FUSE_PASSTHROUGH`, `io_uring + Passthrough`, and a custom Rust Mini-USRBIO prototype on an in-memory filesystem (isolating filesystem overhead from SSD speed):

- **Classic `/dev/fuse` hits a global lock wall:** `perf` showed **31.7% of total 16-CPU time** burned in `__pv_queued_spin_lock_slowpath`, capping throughput at ~100k IOPS.
- **`FUSE_PASSTHROUGH` solves bulk data reads in userspace:** Cached reads match Native (~93–100% IOPS/bandwidth and CPU) with 0% spinlock contention—eliminating the need for a custom kernel module today.
- **Small-file `open()` storms (W3) are the exact remaining gap:** On 10K × 8 KiB open+read+close storms, `merklefsd` reaches **118.8k files/s** (`--ro`) and **78.6k files/s** (`--rw`)—and **172.9k files/s** for `2 KiB` inline files—vs. `322k files/s` Native XFS (a 2.1–4.1× gap). A future Phase 2 (FUSE-BPF or in-kernel read-only fast path) is only justified if small-file open storms dominate real workloads, and it can consume the exact same frozen `DirShard`/`ExtentShard` ABI unchanged.

![W1 4 KiB Random Read IOPS Scaling](results/wsl2-ram/charts/ram_w1_4k_iops_scaling.png)
![W1 p99 Latency and W2 CPU Cost](results/wsl2-ram/charts/ram_w1_w2_latency_cpu.png)
![W3 Small-File Open+Read Storm](results/wsl2-ram/charts/ram_w3_smallfile_storm.png)

<details>
<summary><strong>Full Phase 0 Comparison Table &amp; Repro Commands</strong> (click to expand)</summary>

| Workload | Native | Classic `/dev/fuse` | FUSE-over-`io_uring` | `FUSE_PASSTHROUGH` | `io_uring` + Passthrough | Mini-USRBIO (Rust) |
|---|---:|---:|---:|---:|---:|---:|
| **W1** 4K randread `j1` (IOPS / p99 µs / ms/GiB) | **429.5k** / 123 / 591 | 110.9k / 436 / 13,735 | 35.1k / 1,499 / 5,124 | 409.4k / 136 / 629 | **427.4k** / 132 / 606 | 423.8k / 135 / 1,344 |
| **W1** 4K randread `j4` (IOPS / p99 µs / ms/GiB) | **659.1k** / 309 / 600 | 103.4k / 1,843 / 25,854 | 91.5k / 2,179 / 8,295 | 584.5k / 391 / 704 | **615.1k** / 358 / 671 | 593.1k / 427 / 2,381 |
| **W1** 4K randread `j8` (IOPS / p99 µs / ms/GiB) | **296.0k** / 1,942 / 1,235 | 98.8k / 3,883 / 27,458 | 100.1k / 3,785 / 10,740 | 278.8k / 2,073 / 1,359 | **292.4k** / 1,958 / 1,295 | 262.6k / 2,318 / 6,003 |
| **W2** 1M seq direct (MiB/s / ms/GiB) | **10,416** / 27.7 | 9,372 / 306.6 | 8,522 / 249.2 | **10,517** / 27.3 | **11,411** / 27.4 | 10,003 / 168.6 |
| **W2** 1M seq buffered (MiB/s / ms/GiB) | **38,394** / 106.7 | 35,010 / 124.4 | 35,711 / 120.9 | **41,776** / 98.0 | **38,800** / 105.5 | **53,971** / 138.7 |
| **W3** 10K × 8K storm (files/s / p50 µs / ms/GiB) | **314.2k** / 5.0 / 1,295 | 31.5k / 162.2 / 37,978 | **82.8k** / 38.8 / 7,863 | 40.4k / 137.1 / 28,244 | 77.6k / 44.8 / 7,387 | — |

```bash
# Reproduce Phase 0 benchmarks (Linux 6.14+)
./bench/setup_env.sh --install-deps
./bench/run_all.sh --tier ram \
  --modes native,fuse-classic,fuse-uring,fuse-passthrough,fuse-uring-passthrough,usrbio \
  --perf
```

</details>

---

## 7. Quickstart (Linux 6.14+ with `libfuse 3.17+` & `liburing 2.9+`)

```bash
# Build release binaries (merklefsd, merklefs-casd, merklefs)
cargo build --release -p merklefs-cli

# 1. Ingest directly from a bare Git repo (zero checkout) + build trigram index
ROOT=$(merklefs ingest-git --cas /var/lib/merklefs/cas /srv/repos/monorepo.git main --index --pin main | jq -r .root_shard_id)

# 2. Start merklefsd and mount a writable sandbox
merklefsd --cas /var/lib/merklefs/cas --scratch /var/lib/merklefs/scratch --sock /tmp/mfs.sock &
merklefs --sock /tmp/mfs.sock mount "$ROOT" /mnt/sandbox-1 --name sb1

# 3. Zero-hydration code search (live edit aware, or pipe candidates into ripgrep)
merklefs --sock /tmp/mfs.sock grep sb1 "fn main"
merklefs --sock /tmp/mfs.sock candidates -0 sb1 "fn main" | xargs -0 -I{} rg "fn main" "/mnt/sandbox-1/{}"

# 4. Non-blocking snapshot, instant clone, and live atomic subtree swap
SNAP=$(merklefs --sock /tmp/mfs.sock snapshot sb1 --pin turn-1 | jq -r .new_root_shard_id)
merklefs --sock /tmp/mfs.sock clone "$SNAP" /mnt/sandbox-2 --name sb2
merklefs --sock /tmp/mfs.sock swap-subtree sb2 vendor "$NEW_VENDOR_SHARD"

# 5. Cross-host / microVM lazy sandboxes (Unix, TCP, or AF_VSOCK)
merklefs-casd --cas /srv/cas --listen tcp://0.0.0.0:9443 --auth-token secret &
merklefsd --cas /tmp/cold-cas --scratch /tmp/cold-scratch --sock /tmp/cold.sock \
  --remote tcp://host:9443 --auth-token secret --async-faults &
```

---

## 8. Limitations & Open Questions

- **Platform requirements:** Live FUSE mounts require **Linux 6.14+** (`CONFIG_FUSE_IO_URING=y`, `CONFIG_FUSE_PASSTHROUGH=y`) and `libfuse 3.17+`. All 8 core crates (format, CAS, RPC, delta map, VFS engine, trigram search, Git adapter, SHM protocol) have zero FUSE dependency and pass on standard Linux CI. No Windows ProjFS or macOS frontend exists yet.
- **Not yet implemented:** Reverse `merklefs export-git` (writing a snapshot back to a Git commit), OCI container image adapter, S3/Azure Blob backend for `merklefs-casd`, and segmented lazily fetched trigram indexes for >1M-file cold candidate queries.
- **Open systems questions:** Writable `mmap(MAP_SHARED)` consistency across turn-boundary snapshots, preserving hard links across base-to-delta copy-up without full scans, and when small-file W3 open storms warrant a Phase 2 FUSE-BPF fast path.

---

## 9. Design Docs & Repository Layout

- **[High-Level Architecture Guide](docs/architecture.md)** — Visual walkthrough of the 4-layer stack, CoW snapshots, and zero-hydration search
- **[Original Design Proposal](docs/design.md)** — Narrow-waist ABI, threat model, and Phase 0–2 strategy
- **[Unified Sandbox Storage Stack](docs/sandbox-storage-stack.md)** — How CAS, `merklefs`, `ublk`, and microVM runtimes fit together
- **[Phase 0: FUSE Fast Paths Benchmark Plan](docs/benchmark-plan.md)** & **[Results / `perf` Analysis](docs/phase0-results.md)**
- **[Phase 1: Userspace Core Spec](docs/phase1-design.md)** & **[Live XFS / NVMe Results](docs/phase1-results.md)**
- **[Track 1: Transport-Agnostic CAS RPC & Async Faulting](docs/track1-cas-rpc-design.md)**
- **[Track 2: Content-Addressed Trigram Search (`merklefs grep` & `candidates`)](docs/track2-trigram-index-design.md)**
- **[Track 3: Zero-Checkout Bare Git Adapter (`merklefs-git`)](docs/track3-git-adapter-design.md)**

<details>
<summary><strong>12-Crate Workspace Layout</strong> (click to expand)</summary>

- `crates/merklefs-format/` — Frozen canonical binary `DirShard` (`MKDS`), content-defined multi-level Prolly tree, `ExtentShard` (`MKEX`), domain-separated streaming BLAKE3, strict zero-copy validator
- `crates/merklefs-cas/` — Shared local NVMe CAS (`RENAME_NOREPLACE` + dir `fsync`), 16-way sharded LRU shard cache, detached single-flight `ObjectFetcher` returning GC-pinned `CasFd`, background `Prehydrator`, trusted sidecar trigram index store & GC sweep
- `crates/merklefs-cas-rpc/` — `MKR1` binary framed streaming CAS RPC over Unix/TCP/`AF_VSOCK` (`OP_GET_META`, `OP_GET_BLOB`, `OP_GET_INDEX`, `OP_HAS_OBJECTS`, closure-checked `OP_PUT_*`, principal-scoped `OP_PIN_ROOT`)
- `crates/merklefs-delta/` — Per-mount CoW Delta Map, scratch manager (`FICLONE`), immutable `FrozenLayer`, and atomic `RebasePlan`
- `crates/merklefs-fs/` — Portable multi-mount VFS engine, 3-phase `SNAPSHOT`/`ADVANCE_BASE` materializer, `SWAP_SUBTREE`, lock-free `OverlayTree` search snapshots, local-dir ingester, randomized differential test suite
- `crates/merklefs-index/` — Content-addressed `MKTG` v1 trigram index builder/validator, sound `regex-syntax` query planner + whole-buffer multiline/CRLF verifier, anti-poisoning Merkle `DocTable` checks, post-`SNAPSHOT` Merkle-diff reuse
- `crates/merklefs-git/` — Caller-isolated, collision-checked SHA-1 direct Git packfile/tree -> `DirShard` adapter (`gix-odb` + 64 MiB LRU pack cache, repo-scoped `git-map/v1` cache, strict `.git`/NTFS/HFS confinement)
- `crates/merklefs-fuse/` — Thin `libfuse 3.18+` low-level bindings (`FUSE-over-io_uring`, `ClassicAsync` off-ring `AsyncFaultPool`, kernel-compliant `FuseIoMode`, refcounted LRU `FUSE_PASSTHROUGH`, atomic per-inode `--rw` `attr_timeout`)
- `crates/merklefs-cli/` — `merklefsd` multi-mount daemon (`SO_PEERCRED` + `SCM_RIGHTS`), `merklefs-casd` CAS server, and `merklefs` CLI (`ingest-git`, `ingest-dir`, `index`, `candidates`, `grep`, `mount`, `snapshot`, `clone`, `swap-subtree`)
- `bench/` — Phase 0 (`run_all.sh`), Phase 1 (`run_phase1_bench.sh`), and 4-act end-to-end (`demo.sh`) harnesses, `fio` jobs, C11 `w3_smallfile`, parser, and chart generator
- `usrbio-proto/`, `daemon/`, `client/` — Phase 0 Mini-USRBIO Rust prototype (lock-free SPSC `Ior` + `memfd` `Iov` + `io_uring`)
- `results/` — Reproducible Phase 0 & Phase 1 CSVs, `perf` profiles, and PNG charts

</details>



