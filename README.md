# merklefs

[![CI](https://github.com/kittskevin/merklefs/actions/workflows/ci.yml/badge.svg)](https://github.com/kittskevin/merklefs/actions/workflows/ci.yml)
[![License: MIT](https://img.shields.io/badge/license-MIT-blue.svg)](LICENSE)
[![Rust](https://img.shields.io/badge/rust-12%20crates%20%7C%2030%20tests-orange.svg)](#deep-dive-docs--repository-layout)
[![Linux 6.14+](https://img.shields.io/badge/Linux-6.14%2B%20FUSE%20io__uring%20%2B%20Passthrough-brightgreen.svg)](#headline-benchmarks-linux-618)

**`merklefs`** is a user-mode virtual filesystem that mounts immutable, content-addressed directory trees on demand over modern Linux FUSE (`io_uring` and `FUSE_PASSTHROUGH`), isolates writes in a copy-on-write delta map for instant snapshots and clones, and includes native trigram code search that skips untouched files completely.

Written in Rust across 12 modular crates, it eliminates multi-minute checkouts and cold-`grep` download storms for ephemeral AI coding sandboxes, CI runners, and large monorepos.

- **Near-native bulk read speed in userspace:** Cached file reads bypass userspace via `FUSE_PASSTHROUGH` with no kernel module required (~93–100% of an in-memory XFS filesystem on 16 MiB benchmarks, isolating filesystem overhead from SSD speed).
- **Sub-millisecond snapshot pauses & dense sandboxes:** `< 0.5 ms` writer pause to snapshot a 100K-file workspace (even with durable NVMe `fsync`), and `< 1 MiB` daemon RAM per sandbox (~17 ms/mount across 50 simultaneous clones).
- **Zero-hydration cold code search:** Content-addressed trigram indexes narrow queries to candidate files in memory—hydrating `0` file blobs for candidate listing and fetching only candidate files (plus live local edits) on `grep`, instead of downloading the whole repo.
- **Incremental zero-checkout Git ingestion:** Reads bare Git packfiles directly into Merkle trees and skips untouched subdirectories by reusing cached tree hashes across commits (~60 ms for a 10-file commit in a 50K-file repo vs. ~2 s for a full `git checkout`).

## Live 4-Act Demo

![merklefs 4-Act Live Demo on Linux 6.18](docs/demo-output.svg)

Reproduce locally in ~15 seconds on Linux 6.14+:

```bash
cargo build --release -p merklefs-cli
bash bench/demo.sh                      # defaults: --files 25000 --clones 20
bash bench/demo.sh --files 50000 --clones 50
```

## Headline Benchmarks (Linux 6.18)

Measured on AMD Ryzen 7 7800X3D (Linux `6.18.58`, `libfuse 3.18.3`, `liburing 2.9`). All **12 crates** compile with zero warnings and pass **30/30 tests**.

| Workload | Measured Result | Full Breakdown |
|---|---|---|
| **Bulk Reads (`FUSE_PASSTHROUGH`)** | **763k** 4K IOPS (~96% of in-memory XFS), **11.4 GiB/s** direct sequential | [Phase 1 Results](docs/phase1-results.md) |
| **100K-File Durable Snapshot (`fsync`)** | **`< 0.5 ms`** writer pause (`0.24–0.34 ms` measured; XFS reflinks, `0` byte copies) | [Phase 1 Results](docs/phase1-results.md) |
| **50 Simultaneous Writable Clones** | **~17 ms / sandbox**, **`< 1 MiB`** daemon RAM per sandbox (`~774 KiB` measured) | [Phase 1 Results](docs/phase1-results.md) |
| **100K-File Cold Remote Code Search** | **0** blobs fetched on `candidates` (`< 1 ms` warm); **5 / 10,007** blobs on `grep` (`< 1 ms` warm) | [Track 2 Design & Results](docs/track2-trigram-index-design.md) |
| **50K-File Bare Git Ingestion (Zero Checkout)** | **~60 ms** incremental commit (`10` changed files, `99/100` subtrees reused vs. `~2 s` `git checkout`) | [Track 3 Design & Results](docs/track3-git-adapter-design.md) |
| **Remote Miss Fault Isolation** | `150 ms` remote blob miss leaves concurrent cached reads unblocked (`<1 ms`) | [Track 1 Design](docs/track1-cas-rpc-design.md) |

## Architecture

`merklefs` separates **source formats** (Git, local directories, future OCI layers) from a **frozen content-addressed storage layer** and a **fast per-sandbox FUSE runtime**:

```mermaid
flowchart TB
    L1["1. Format Adapters (Userspace, Zero Checkout)<br/>Bare Git packfile importer (merklefs-git) · Local directory ingester"]
    L2["2. Content-Addressed Storage Layer<br/>Immutable Merkle directory trees · Chunked large files · Sidecar trigram indexes"]
    L3["3. Remote Storage Server (merklefs-casd)<br/>Streaming binary RPC over Unix, TCP, or AF_VSOCK · Integrity-checked writes"]
    L4["4. Per-Sandbox FUSE Daemon (merklefsd)<br/>FUSE-over-io_uring + selective passthrough · Copy-on-Write Delta Map · Live trigram grep"]
    U["POSIX Apps, Compilers & AI Coding Agents"]

    L1 --> L2
    L2 <-->|"Lazy fetch & delta push"| L3
    L3 <-->|"VM / cross-host boundary"| L4
    L4 <-->|"Standard files + native grep/candidates"| U
```

### Core Design Calls

- **Format-agnostic narrow waist:** Every tree is stored as canonical, sorted binary directory shards (inlining files up to 4 KiB) plus content-addressed blobs and 4 MiB chunks for large files. Git stays an isolated userspace adapter rather than leaking into the filesystem core.
- **Measure before writing kernel code:** Phase 0 proved that modern Linux `FUSE_PASSTHROUGH` + `FUSE-over-io_uring` already delivers native bulk read speed in userspace—avoiding kernel-module complexity while leaving a clean binary ABI if a future in-kernel fast path is ever justified.
- **Instant copy-on-write mutations:** Each sandbox holds a lightweight in-memory delta map backed by `FICLONE` reflinks, giving sub-millisecond snapshot pauses, O(1) clones, and live atomic subtree swaps (`vendor/`, `node_modules/`).
- **Zero-hydration code search:** Content-addressed trigram indexes are verified against Merkle directory metadata, merged lock-free with live uncommitted edits, and reused across snapshots via metadata-only Merkle diffs.

## Evolution from `ProjGit` → Why `merklefs` Supersedes It

`merklefs` builds directly on lessons learned from an earlier Git-coupled virtual filesystem ([`ProjGit`](https://github.com/kittskevin/projgit)), rethinking monorepo virtualization for Linux 6.14+ kernels and multi-tenant AI agent fleets:

| Dimension | `ProjGit` (Prior Gen) | `merklefs` (This Repo) |
|---|---|---|
| **Core Abstraction** | Coupled to Git objects, packfiles, and index state | Format-agnostic Merkle trees and blobs; Git lives in a separate, caller-isolated adapter |
| **Linux Data Path** | Classic FUSE / host checkout virtualization | Linux 6.14+ FUSE-over-`io_uring` + selective `FUSE_PASSTHROUGH` (near-native bulk reads, no kernel module) |
| **Snapshots & Branching** | Local mutable overlay tied to one checkout | In-daemon CoW delta map (`< 0.5 ms` 100K-file snapshot pause, O(1) clones, live atomic subtree swap) |
| **Multi-Host / VM Isolation** | Single-host filesystem | Transport-agnostic streaming RPC (Unix / TCP / `AF_VSOCK`) with delta push and async fault isolation |
| **Code Search (`grep`)** | POSIX tree walk hydrates untouched remote files | Native trigram index + live delta overlay (hydrates only matching candidate files, `0` blobs for candidate listing) |
| **Git Ingestion** | Coupled to working-tree lifecycle | Direct collision-checked SHA-1 packfile ingestion that skips untouched subtrees across commits (zero checkout) |

## Quickstart (Linux 6.14+ with `libfuse 3.17+` & `liburing 2.9+`)

```bash
# Build release binaries (merklefsd, merklefs-casd, merklefs)
cargo build --release -p merklefs-cli

# 1a. Ingest directly from a bare Git repo (zero checkout!) + build trigram index
ROOT=$(merklefs ingest-git --cas /var/lib/merklefs/cas /srv/repos/monorepo.git main --index --pin main | jq -r .root_shard_id)

# 1b. Or start merklefsd and ingest an existing local directory
merklefsd --cas /var/lib/merklefs/cas --scratch /var/lib/merklefs/scratch --sock /tmp/mfs.sock &
ROOT=$(merklefs --sock /tmp/mfs.sock ingest-dir /path/to/repo --index | jq -r .root_shard_id)

# 2. Mount a writable sandbox (instant O(1) mount with copy-on-write isolation)
merklefs --sock /tmp/mfs.sock mount "$ROOT" /mnt/sandbox-1 --name sb1

# 3. Zero-hydration code search (live edit aware, or pipe candidates straight into ripgrep)
merklefs --sock /tmp/mfs.sock grep sb1 "fn main"
merklefs --sock /tmp/mfs.sock candidates -0 sb1 "fn main" | xargs -0 -I{} rg "fn main" "/mnt/sandbox-1/{}"

# 4. Sub-millisecond snapshot, O(1) clone, and live atomic subtree swap
SNAP=$(merklefs --sock /tmp/mfs.sock snapshot sb1 --pin turn-1 | jq -r .new_root_shard_id)
merklefs --sock /tmp/mfs.sock clone "$SNAP" /mnt/sandbox-2 --name sb2
merklefs --sock /tmp/mfs.sock swap-subtree sb2 vendor "$NEW_VENDOR_SHARD"

# 5. Cross-host / microVM lazy sandboxes (Unix, TCP, or AF_VSOCK)
merklefs-casd --cas /srv/cas --listen tcp://0.0.0.0:9443 --auth-token secret &
merklefsd --cas /tmp/cold-cas --scratch /tmp/cold-scratch --sock /tmp/cold.sock \
  --remote tcp://host:9443 --auth-token secret --async-faults &
```

## Honest Trade-offs & Roadmap

- **Platform requirements:** Live FUSE mounts require **Linux 6.14+** (`CONFIG_FUSE_IO_URING=y`, `CONFIG_FUSE_PASSTHROUGH=y`) and `libfuse 3.17+`. All 8 core crates (format, CAS, RPC, delta map, VFS engine, trigram search, Git adapter, SHM protocol) have zero FUSE dependency and run on standard Linux CI. No Windows ProjFS or macOS frontend exists yet.
- **Remaining small-file `open()` gap (Phase 2 bar):** On 10K × 8 KiB small-file storms, userspace `merklefsd` reaches **118.8k files/s** read-only and **78.6k files/s** read-write (`172.9k files/s` for 2 KiB inline files) vs. `322k files/s` on Native XFS—a 2.1–4.1× gap. Only if metadata open storms bottleneck real workloads does a Phase 2 FUSE-BPF / in-kernel read-only fast path pay off, and it can consume the exact same frozen binary shards without changing the format.
- **Not yet implemented:** Reverse `merklefs export-git` (writing a snapshot back to a Git commit), OCI container image adapter, S3/Azure Blob backend for `merklefs-casd`, and segmented lazily fetched trigram indexes for >1M-file cold candidate queries.

## Deep Dive Docs & Repository Layout

### Design Specs & Empirical Reports

- [Architecture & Design Doc](docs/design.md) — Narrow-waist ABI, threat model, and Phase 0–2 roadmap
- [Unified Sandbox Storage Stack](docs/sandbox-storage-stack.md) — How CAS, `merklefs`, `ublk`, and microVM runtimes fit together
- [Phase 0: FUSE Fast Paths Benchmark Plan](docs/benchmark-plan.md) & [Results / `perf` Analysis](docs/phase0-results.md)
- [Phase 1: Userspace Core Design](docs/phase1-design.md) & [Live XFS / NVMe Benchmark Results](docs/phase1-results.md)
- [Track 1: Transport-Agnostic CAS RPC & Off-Ring Async Faulting](docs/track1-cas-rpc-design.md)
- [Track 2: Content-Addressed Trigram Search (`merklefs grep` & `candidates`)](docs/track2-trigram-index-design.md)
- [Track 3: Zero-Checkout Git-to-`DirShard` Format Adapter (`merklefs-git`)](docs/track3-git-adapter-design.md)

<details>
<summary><strong>Implementation Details & 12-Crate Workspace Layout</strong> (click to expand)</summary>

- `crates/merklefs-format/` — Frozen canonical binary `DirShard` (`MKDS`), content-defined multi-level Prolly tree, `ExtentShard` (`MKEX`), domain-separated streaming BLAKE3, strict zero-copy validator
- `crates/merklefs-cas/` — Shared local NVMe CAS (`RENAME_NOREPLACE` + dir `fsync`), 16-way sharded LRU shard cache, detached single-flight `ObjectFetcher` returning GC-pinned `CasFd`, background `Prehydrator`, trusted sidecar trigram index store & GC sweep
- `crates/merklefs-cas-rpc/` — `MKR1` binary framed streaming CAS RPC over Unix/TCP/`AF_VSOCK` (`OP_GET_META`, `OP_GET_BLOB`, `OP_GET_INDEX`, `OP_HAS_OBJECTS`, closure-checked `OP_PUT_*`, principal-scoped `OP_PIN_ROOT`)
- `crates/merklefs-delta/` — Per-mount CoW Delta Map, scratch manager (`FICLONE`), immutable `FrozenLayer`, and atomic `RebasePlan`
- `crates/merklefs-fs/` — Portable multi-mount VFS engine, 3-phase `SNAPSHOT`/`ADVANCE_BASE` materializer, `SWAP_SUBTREE`, lock-free `OverlayTree` search snapshots, local-dir ingester, randomized differential test suite
- `crates/merklefs-index/` — Content-addressed `MKTG` v1 trigram index builder/validator, sound `regex-syntax` query planner + whole-buffer multiline/CRLF verifier, anti-poisoning Merkle `DocTable` checks, post-`SNAPSHOT` Merkle-diff reuse
- `crates/merklefs-git/` — Caller-isolated, collision-checked SHA-1 direct Git packfile/tree -> `DirShard` adapter (`gix-odb` + 64 MiB LRU pack cache, repo-scoped `git-map/v1` cache, strict `.git`/NTFS/HFS confinement)
- `crates/merklefs-fuse/` — Thin `libfuse 3.18+` low-level bindings (`FUSE-over-io_uring`, `ClassicAsync` off-ring `AsyncFaultPool`, kernel-compliant `FuseIoMode`, refcounted LRU `FUSE_PASSTHROUGH`, atomic per-inode `--rw` `attr_timeout`)
- `crates/merklefs-cli/` — `merklefsd` multi-mount daemon (`SO_PEERCRED` + `SCM_RIGHTS`), `merklefs-casd` CAS server, and `merklefs` CLI (`ingest-git`, `ingest-dir`, `index`, `candidates`, `grep`, `mount`, `snapshot`, `clone`, `swap-subtree`)
- `bench/` — Live 4-act demo (`demo.sh`), Phase 0 (`run_all.sh`) & Phase 1 (`run_phase1_bench.sh`) harnesses, `fio` jobs, C11 `w3_smallfile`, parser, and chart generator
- `usrbio-proto/`, `daemon/`, `client/` — Phase 0 Mini-USRBIO Rust prototype (lock-free SPSC `Ior` + `memfd` `Iov` + `io_uring`)
- `results/` — Reproducible Phase 0 & Phase 1 CSVs, `perf` profiles, and PNG charts

</details>

## Phase 0 Empirical Results (Linux 6.18 + `libfuse 3.18.3`)

### TL;DR: What Phase 0 Proved
- **Classic `/dev/fuse` hits a global lock wall** (~100k IOPS ceiling, up to 43× Native CPU).
- **`FUSE_PASSTHROUGH` makes cached file reads basically native speed** (~90–100% of Native IOPS/bandwidth and CPU)—reading file data is already solved in userspace, so we do **not** need a kernel module yet.
- **Opening thousands of tiny files (W3) is the real remaining gap:** `FUSE_PASSTHROUGH` is still **7.8× slower than Native** on 10K × 8 KiB files; **FUSE-over-`io_uring`** speeds it up **2.6×** (4.8× less CPU) to **3.8× behind Native**—and for one-shot tiny files, setting up passthrough actually costs ~6% *more* than serving 8 KiB directly over `io_uring`.
- **`merklefs` Phase 1 rule:** Run on **FUSE-over-`io_uring`** and attach **`FUSE_PASSTHROUGH` selectively** (larger files `> 16–32 KiB` or cached per-inode `backing_id`). Only invest in Phase 2 (FUSE-BPF / kernel module) if real agent workloads are bottlenecked by that remaining 3.8× small-file open gap or multi-mount metadata RAM.

**Environment:** Linux `6.18.58.1-microsoft-standard-WSL2` (`CONFIG_FUSE_IO_URING=y`, `CONFIG_FUSE_PASSTHROUGH=y`), AMD Ryzen 7 7800X3D (8C/16T), 7.8 GiB RAM, `libfuse 3.18.3` + `liburing 2.9`, `fio 3.28` (`iodepth_batch_submit=16`, `invalidate=0`), RAM-backed loop `ext4` (`-E lazy_itable_init=0`). See [`docs/phase0-results.md`](docs/phase0-results.md) for the full analysis and methodology audit.

| Workload | Native | Classic `/dev/fuse` | FUSE-over-`io_uring` | `FUSE_PASSTHROUGH` | `io_uring` + Passthrough | Mini-USRBIO (Rust) |
|---|---:|---:|---:|---:|---:|---:|
| **W1** 4K randread `j1` (IOPS / p99 µs / ms/GiB) | **429.5k** / 123 / 591 | 110.9k / 436 / 13,735 | 35.1k / 1,499 / 5,124 | 409.4k / 136 / 629 | **427.4k** / 132 / 606 | 423.8k / 135 / 1,344 |
| **W1** 4K randread `j4` (IOPS / p99 µs / ms/GiB) | **659.1k** / 309 / 600 | 103.4k / 1,843 / 25,854 | 91.5k / 2,179 / 8,295 | 584.5k / 391 / 704 | **615.1k** / 358 / 671 | 593.1k / 427 / 2,381 |
| **W1** 4K randread `j8` (IOPS / p99 µs / ms/GiB) | **296.0k** / 1,942 / 1,235 | 98.8k / 3,883 / 27,458 | 100.1k / 3,785 / 10,740 | 278.8k / 2,073 / 1,359 | **292.4k** / 1,958 / 1,295 | 262.6k / 2,318 / 6,003 |
| **W2** 1M seq direct (MiB/s / ms/GiB) | **10,416** / 27.7 | 9,372 / 306.6 | 8,522 / 249.2 | **10,517** / 27.3 | **11,411** / 27.4 | 10,003 / 168.6 |
| **W2** 1M seq buffered (MiB/s / ms/GiB) | **38,394** / 106.7 | 35,010 / 124.4 | 35,711 / 120.9 | **41,776** / 98.0 | **38,800** / 105.5 | **53,971** / 138.7 |
| **W3** 10K × 8K storm (files/s / p50 µs / ms/GiB) | **314.2k** / 5.0 / 1,295 | 31.5k / 162.2 / 37,978 | **82.8k** / 38.8 / 7,863 | 40.4k / 137.1 / 28,244 | 77.6k / 44.8 / 7,387 | — |

### Charts

![W1 4 KiB Random Read IOPS Scaling](results/wsl2-ram/charts/ram_w1_4k_iops_scaling.png)
![W1 p99 Latency and W2 CPU Cost](results/wsl2-ram/charts/ram_w1_w2_latency_cpu.png)
![W3 Small-File Open+Read Storm](results/wsl2-ram/charts/ram_w3_smallfile_storm.png)

### `perf` Kernel Hotspot Findings (W1 `j8`, `cpu-clock`)

- **Classic `/dev/fuse`:** **31.7% of total 16-CPU time** (`16.34% fio` + `15.38% fuse_worker`) burns in `__pv_queued_spin_lock_slowpath`, confirming the global `/dev/fuse` queue lock wall that caps IOPS at ~99–111k regardless of thread count.
- **FUSE-over-`io_uring`:** Eliminates `fuse_worker` spinlock contention (`15.38% → 0%`), cuts CPU-ms/GiB **2.5×** on W1 and **4.8×** on W3, and boosts small-file open+read throughput **2.6×** (`31.5k → 82.8k files/s`) with unmodified POSIX binaries.
- **`FUSE_PASSTHROUGH`:** Drops spinlock overhead to **0%** and tracks Native on W1/W2 (`615.1k` vs `659.1k` at `j4`, `10.5–11.4 GiB/s` direct at `27.3 ms/GiB`). However, on **W3 (10K × 8 KiB small files)** it drops to **40.4k files/s** (7.8× slower than Native) because `open()` + `FUSE_DEV_IOC_BACKING_OPEN` + `release()` still round-trip to userspace. Even combined with `io_uring` (`77.6k files/s`), per-open backing-fd ioctls trail pure `io_uring` (`82.8k files/s`) by 6.4% on single-read 8 KiB files.
- **Mini-USRBIO:** Achieves **98.7% of Native at `j1`** (`423.8k` vs `429.5k IOPS`), **90.0% at `j4`** (`593.1k` vs `659.1k`), and **10.0 GiB/s direct / 54.0 GiB/s buffered** via lock-free SPSC rings (`Ior`) + zero-copy `io_uring` reads into `Iov`. Initial `perf` profiling caught 49.9% CPU in tight client spin-polling at 8+8=16 threads; adding adaptive `spin_loop → yield_now → 20 µs sleep` backoff cut W2 direct CPU-ms/GiB **2.8×** (`442 → 169 ms/GiB`) and W1 `j8` CPU **1.7×** (`10,395 → 6,003 ms/GiB`).

### When to Use Which

| Path | Best Fit | Trade-offs | Real-World Examples |
|---|---|---|---|
| **FUSE-over-`io_uring`** | Unmodified POSIX apps reading remote, sparse, or unhydrated objects (and small-file storms where passthrough ioctl costs exceed a single read) | Still copies/crosses kernel↔user on data path; requires Linux 6.14+ & `libfuse 3.17+` | Next-gen `gcsfuse`, `Mountpoint for S3`, `JuiceFS` |
| **`FUSE_PASSTHROUGH`** | Unmodified POSIX apps reading locally hydrated CAS files (monorepos, build caches, agent workspaces) | Requires `CAP_SYS_ADMIN`; `open()`-time decision; still pays userspace hop per `open()`/`release()` on W3 | `merklefs` Phase 1 hydrated blobs, Android/container FUSE caches |
| **USRBIO (FUSE meta + SHM `Ior`/`Iov`)** | Custom AI dataloaders, checkpoint writers, KV-cache/RDMA storage engines needing peak IOPS & zero-copy | Requires client SDK integration (not transparent to unmodified POSIX tools) | DeepSeek **3FS** (`USRBIO`) |
| **In-Kernel Fast Path (`merklefs` / FUSE-BPF)** | Multi-tenant sandboxes hit by W3 small-file storms (closing the remaining **3.8× W3 gap** between `82.8k` and `314.2k files/s`) + shared cross-mount metadata RAM | Higher kernel/eBPF engineering surface; justified only when W3 or mount-count RAM dominates | `merklefs` Phase 2 (see [docs/design.md](docs/design.md)) |

## Reproducing Phase 0 (Linux 6.14+)

```bash
# 1. Verify kernel FUSE features, install tools, build liburing 2.9, libfuse 3.18.3, w3_smallfile, and Mini-USRBIO
./bench/setup_env.sh --install-deps

# 2. Run all modes (Native, Classic FUSE, FUSE-over-io_uring, FUSE Passthrough, io_uring+Passthrough, Mini-USRBIO)
./bench/run_all.sh --tier ram \
  --modes native,fuse-classic,fuse-uring,fuse-passthrough,fuse-uring-passthrough,usrbio \
  --perf
```

Results land in `results/<timestamp>/` (`summary.csv`, `summary.md`, `perf/`, and `charts/`).


