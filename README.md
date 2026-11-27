# merklefs

[![License: MIT](https://img.shields.io/badge/license-MIT-blue.svg)](LICENSE)
[![Rust](https://img.shields.io/badge/rust-12%20crates%20%7C%2030%20tests-orange.svg)](#repository-layout)
[![Linux 6.14+](https://img.shields.io/badge/Linux-6.14%2B%20FUSE%20io__uring%20%2B%20Passthrough-brightgreen.svg)](#whats-working--empirically-proven-linux-618)

A format-agnostic, shard-addressed Merkle virtual filesystem with an in-daemon Copy-on-Write Delta Map, sub-millisecond O(changed files) snapshotting, atomic subtree swaps, transport-agnostic CAS RPC, zero-hydration trigram code search, and direct bare-Git packfile ingestion—built for ephemeral AI agent sandboxes, large monorepos, and multi-hundred-GB artifact trees.

## System Architecture

```mermaid
flowchart TB
    subgraph Adapters["Userspace Format Adapters (Zero Checkout)"]
        GIT["merklefs-git<br/>Bare Git packfile / tree<br/>(collision-checked SHA-1 + git-map/v1)"]
        DIR["ingest-dir<br/>Local directory ingester"]
    end

    subgraph ABI["Frozen Narrow-Waist CAS ABI (BLAKE3)"]
        CAS["Shared NVMe CasStore<br/>DirShard (Prolly, <=4 KiB inline)<br/>ExtentShard (4 MiB chunks + sparse holes)<br/>MKTG v1 TrigramShard (sidecar)"]
    end

    subgraph Remote["VM-Friendly Trust Boundary (MKR1 Binary RPC)"]
        CASD["merklefs-casd<br/>Unix / TCP / AF_VSOCK<br/>Closure-checked PUT + streamed OP_GET_INDEX"]
    end

    subgraph Sandbox["Guest / Host Sandbox Runtime (merklefsd)"]
        FUSE["libfuse 3.18+ Frontend<br/>FUSE-over-io_uring + selective FUSE_PASSTHROUGH<br/>+ ClassicAsync off-ring AsyncFaultPool"]
        VFS["MountInstance (Per-Sandbox)<br/>CoW Delta Map (XFS/btrfs FICLONE)<br/>3-Phase SNAPSHOT / CLONE / SWAP_SUBTREE"]
        IDX["Zero-Hydration SearchEngine<br/>MKTG Index + Lock-Free OverlayTree<br/>+ Post-SNAPSHOT Merkle-Diff Reuse"]
    end

    GIT --> CAS
    DIR --> CAS
    CAS <-->|"OP_GET_META / OP_GET_BLOB / OP_GET_INDEX<br/>OP_HAS_OBJECTS / OP_PUT_* / OP_PIN_ROOT"| CASD
    CASD <-->|"Cold lazy hydration + delta push"| FUSE
    FUSE <--> VFS
    VFS <--> IDX
    IDX -->|"merklefs grep / candidates"| CLI["Agent / CLI / ripgrep"]
    FUSE -->|"Standard POSIX syscalls"| CLI
```

### Design Principles

- **Narrow-waist ABI:** Frozen canonical binary directory shards (`DirShard` / multi-level Prolly tree, `<=4 KiB` inline) + `ExtentShard` (`4 MiB` chunks with sparse holes) + content-addressed blobs (`Hash256`, domain-separated BLAKE3). Format adapters (Git, OCI, artifacts) stay cleanly decoupled in userspace.
- **VM-friendly trust boundary:** Transport-agnostic binary streaming CAS RPC (`MKR1` over Unix, TCP, or `AF_VSOCK`) with server-side closure checks, principal-scoped CAS root pins, and read-only streamed trigram index fetch (`OP_GET_INDEX`).
- **Measure before writing kernel code:** Guest-side `libfuse 3.18+` over **FUSE-over-`io_uring`** + selective **`FUSE_PASSTHROUGH`** onto local NVMe CAS already achieves **93–100% of Native XFS bulk read speed** and **~774 KiB/sandbox** across 50 simultaneous clones—deferring kernel/FUSE-BPF code until small-file open storms actually dominate real workloads.
- **Zero-hydration code search:** Content-addressed `MKTG` v1 sidecar trigram indexes verified against Merkle `DirShard` metadata and merged lock-free with the live CoW Delta Map (`merklefs grep` & `merklefs candidates`), plus metadata-only Merkle-diff index reuse across `SNAPSHOT`s.

## Live 4-Act Demo Output

![merklefs 4-Act Live Demo on Linux 6.18](docs/demo-output.svg)

Reproduce locally in ~15 seconds:

```bash
cargo build --release -p merklefs-cli
bash bench/demo.sh                      # defaults: --files 25000 --clones 20
bash bench/demo.sh --files 50000 --clones 50
```

## Evolution from `ProjGit` → Why `merklefs` Supersedes It

`merklefs` was designed from lessons learned building a Git-coupled virtual filesystem (`ProjGit`) and rethinking virtualized monorepo storage for modern Linux 6.14+ kernels and multi-tenant AI agent fleets:

| Dimension | `ProjGit` (Prior Gen) | `merklefs` (This Repo) |
|---|---|---|
| **Core Abstraction** | Coupled to Git objects, packfiles, and Git index semantics | **Format-agnostic Merkle narrow waist** (`DirShard` Prolly + `ExtentShard` + BLAKE3 CAS); Git is an isolated userspace adapter (`merklefs-git`) |
| **Linux Fast Path** | Classic FUSE / host checkout virtualization | **Linux 6.14+ FUSE-over-`io_uring` + selective `FUSE_PASSTHROUGH`** (95.7% Native XFS 4K IOPS, 11.4 GiB/s direct, zero kernel module) |
| **Mutations & Branching** | Local mutable overlay tied to a single checkout | **In-daemon CoW Delta Map (`FICLONE` reflinks)**: `0.24–0.34 ms` 100K-file `SNAPSHOT` seal pause, `17 ms` O(1) `CLONE`, live atomic `SWAP_SUBTREE` |
| **VM / Multi-Host Isolation** | Single-host filesystem | **Transport-agnostic `MKR1` CAS RPC** (Unix / TCP / `AF_VSOCK`) with closure checks, principal-scoped CAS pins, delta `snapshot --push`, and off-ring fault isolation |
| **Agent Code Search (`grep`)** | POSIX walk hydrates every untouched file from remote storage | **Native content-addressed `MKTG` v1 trigram search** (`merklefs grep`/`candidates`): `0` blobs on `candidates`, `5/10,007` blobs on 100k-file cold `grep` (**500× fewer blobs** than POSIX `grep`), live Delta-Map & post-`SNAPSHOT` Merkle-diff aware |
| **Git Ingestion** | Tied to Git repo lifecycle | **Caller-isolated zero-checkout `merklefs-git`**: collision-checked SHA-1 packfile -> `DirShard` (`62 ms` incremental 50K-file commit = **33× faster** than `git checkout`) |

## What's Working & Empirically Proven (Linux 6.18)

All **12 Rust crates** compile cleanly with zero warnings and pass **30/30 tests** (including live Linux 6.18 FUSE, cross-host lazy sandbox push/clone, 150 ms remote fault isolation, Delta-Map differential search, and bare packfile Git ingestion tests).

| Capability | Measured Result (Linux 6.18, Ryzen 7 7800X3D) | Reference |
|---|---:|---|
| **16 MiB Bulk Read (`FUSE_PASSTHROUGH`)** | **763.2k** 4K IOPS (`95.7%` Native XFS), **11.4 GiB/s** direct seq | [Phase 1 Results](docs/phase1-results.md) |
| **Chunked 64 MiB (`ExtentShard` + `io_uring`)** | **177.3k** 4K IOPS, **12.4 GiB/s** direct, `2.07 ms` 1-chunk CoW snapshot (`cow_reflinks=1, cow_copies=0`) | [Phase 1 Results](docs/phase1-results.md) |
| **W3 Small-File Storm (10K × 8K / 2K inline)** | **118.8k** f/s (`--ro`), **78.6k** f/s (`--rw` +14% via per-inode `attr_timeout`), **172.9k** f/s (2K inline) | [Phase 1 Results](docs/phase1-results.md) |
| **Durable NVMe 100K-File `SNAPSHOT` (`fsync`)** | **`0.24–0.34 ms` writer seal pause** (`cow_reflinks=20, cow_copies=0` on XFS) | [Phase 1 Results](docs/phase1-results.md) |
| **50× Simultaneous Sandbox `CLONE`s (100K files)** | **`17.2 ms / mount`**, **`~774 KiB` daemon `VmRSS` / sandbox** (1 shared shard cache) | [Phase 1 Results](docs/phase1-results.md) |
| **Remote CAS Fault Isolation (`--async-faults`)** | `150 ms` remote miss on file A leaves cached reads on file B unblocked (`<1 ms`) | [Track 1 Design](docs/track1-cas-rpc-design.md) |
| **100,002-File Cold-CAS `merklefs candidates`** | **`0` blobs hydrated** (`0.36 ms` warm; `863 ms` cold stream + 100k Merkle `DocTable` verify) | [Track 2 Design](docs/track2-trigram-index-design.md) |
| **100,002-File Cold-CAS `merklefs grep`** | **`5 / 10,007` blobs hydrated** (`24.5 KiB`, `15.6 ms` cold / **`0.52 ms`** warm; skips 2×5 MiB binaries) | [Track 2 Design](docs/track2-trigram-index-design.md) |
| **Live Edit & Post-`SNAPSHOT` `merklefs grep`** | **`0.42 ms`** live FUSE edit; **`0.55 ms`** post-`SNAPSHOT` Merkle-diff reuse (**`0` unchanged blobs hydrated**) | [Track 2 Design](docs/track2-trigram-index-design.md) |
| **50K-File Bare Git `ingest-git` (Zero Checkout)** | **`62 ms`** incremental commit (10 changed files, **`99/100` subtrees reused**, **33× faster** than `git checkout`); `5.06 s` cold + `--index` | [Track 3 Design](docs/track3-git-adapter-design.md) |

## Quickstart (Linux 6.14+ with `libfuse 3.17+` & `liburing 2.9+`)

```bash
# Build release binaries (merklefsd, merklefs-casd, merklefs)
cargo build --release -p merklefs-cli

# Run the self-contained 4-act live demo (bare Git ingest, cold remote grep vs POSIX grep,
# live edit + snapshot --push + cross-host clone + swap-subtree, and 20x sandbox fleet):
bash bench/demo.sh                      # defaults: --files 25000 --clones 20
bash bench/demo.sh --files 50000 --clones 50

# 1a. Ingest directly from a bare Git repo (zero checkout!) + build MKTG v1 trigram index
ROOT=$(merklefs ingest-git --cas /var/lib/merklefs/cas /srv/repos/monorepo.git main --index --pin main | jq -r .root_shard_id)

# 1b. Or start merklefsd and ingest an existing local directory
merklefsd --cas /var/lib/merklefs/cas --scratch /var/lib/merklefs/scratch --sock /tmp/mfs.sock &
ROOT=$(merklefs --sock /tmp/mfs.sock ingest-dir /path/to/repo --index | jq -r .root_shard_id)

# 2. Mount writable sandbox (O(1) mount, FUSE-over-io_uring + FUSE_PASSTHROUGH + FICLONE CoW)
merklefs --sock /tmp/mfs.sock mount "$ROOT" /mnt/sandbox-1 --name sb1

# 3. Zero-hydration code search (live Delta-Map aware, or feed candidates to ripgrep)
merklefs --sock /tmp/mfs.sock grep sb1 "fn main"
merklefs --sock /tmp/mfs.sock candidates -0 sb1 "fn main" | xargs -0 -I{} rg "fn main" "/mnt/sandbox-1/{}"

# 4. Sub-millisecond snapshot, O(1) clone, and atomic subtree swap
SNAP=$(merklefs --sock /tmp/mfs.sock snapshot sb1 --pin turn-1 | jq -r .new_root_shard_id)
merklefs --sock /tmp/mfs.sock clone "$SNAP" /mnt/sandbox-2 --name sb2
merklefs --sock /tmp/mfs.sock swap-subtree sb2 vendor "$NEW_VENDOR_SHARD"

# 5. Cross-host / microVM lazy sandboxes (Unix, TCP, or AF_VSOCK)
merklefs-casd --cas /srv/cas --listen tcp://0.0.0.0:9443 --auth-token secret &
merklefsd --cas /tmp/cold-cas --scratch /tmp/cold-scratch --sock /tmp/cold.sock \
  --remote tcp://host:9443 --auth-token secret --async-faults &
```

## Honest Trade-offs & Roadmap

- **Platform requirements:** Live FUSE mounts require **Linux 6.14+** (`CONFIG_FUSE_IO_URING=y`, `CONFIG_FUSE_PASSTHROUGH=y`) and `libfuse 3.17+`. The core ABI, CAS, RPC, Delta Map, trigram search engine, and Git adapter crates have zero FUSE dependency and build/test on any standard Linux host (verified in GitHub Actions CI). No Windows ProjFS or macOS frontend exists yet.
- **Small-file `open()` gap (Phase 2 bar):** On 10K × 8 KiB small-file storms (W3), userspace `merklefsd` achieves **118.8k f/s (`--ro`) / 78.6k f/s (`--rw`)** (`172.9k f/s` on 2 KiB inline) vs. `322k f/s` Native XFS—a 2.1–4.1× remaining gap. If real agent workloads are ever bottlenecked by metadata open storms across hundreds of mounts per host, Phase 2 (FUSE-BPF or in-kernel read-only fast path) can consume the exact same frozen `MKDS`/`MKEX` binary shards without an ABI rewrite.
- **Not yet implemented:** Reverse `merklefs export-git` (writing a snapshot back to a Git commit), OCI image layer adapter, cloud object-store backend (S3/Azure Blob) for `merklefs-casd`, and segmented lazily fetched trigram indexes for >1M-file cold `candidates`.

## Docs

- [Architecture & Design Doc](docs/design.md)
- [Unified Sandbox Storage Stack (CAS, `merklefs`, `ublk`, Runtimes)](docs/sandbox-storage-stack.md)
- [Phase 0: Linux FUSE Fast Paths Benchmark Plan](docs/benchmark-plan.md)
- [Phase 0: Results & Architectural Assessment](docs/phase0-results.md)
- [Phase 1: Userspace Core Design Spec](docs/phase1-design.md)
- [Phase 1: Live Benchmark Results](docs/phase1-results.md)
- [Track 1: Transport-Agnostic CAS RPC & Async Faulting Design](docs/track1-cas-rpc-design.md)
- [Track 2: Content-Addressed Trigram Search (`merklefs grep` & `merklefs candidates`)](docs/track2-trigram-index-design.md)
- [Track 3: Zero-Checkout Git-to-`DirShard` Format Adapter (`merklefs-git`)](docs/track3-git-adapter-design.md)

## Repository Layout

- `crates/merklefs-format/` — Frozen canonical binary `DirShard`, content-defined multi-level Prolly tree, `ExtentShard`, streaming BLAKE3, strict zero-copy validator
- `crates/merklefs-cas/` — Shared local NVMe CAS (`RENAME_NOREPLACE` + dir `fsync`), 16-way sharded LRU shard cache, detached single-flight `ObjectFetcher` returning pinned `CasFd`, GC pinning, `Prehydrator`, trusted sidecar trigram index store
- `crates/merklefs-cas-rpc/` — `MKR1` binary framed streaming CAS RPC over Unix/TCP/`AF_VSOCK` (`OP_GET_META`, `OP_GET_BLOB`, `OP_GET_INDEX`, `OP_HAS_OBJECTS`, closure-checked `OP_PUT_*`, principal-scoped `OP_PIN_ROOT`)
- `crates/merklefs-delta/` — Per-mount CoW Delta Map, scratch manager (`FICLONE`), immutable `FrozenLayer`, and atomic `RebasePlan`
- `crates/merklefs-fs/` — Portable multi-mount VFS engine, 3-phase `SNAPSHOT`/`ADVANCE_BASE` materializer, `SWAP_SUBTREE`, lock-free `OverlayTree` search snapshots, local-dir ingester, differential test suite
- `crates/merklefs-index/` — Content-addressed `MKTG` v1 trigram index builder/validator, sound `regex-syntax` query planner + multiline verifier, Merkle-diff post-`SNAPSHOT` reuse, and Delta-Map-aware `SearchEngine`
- `crates/merklefs-git/` — Zero-checkout, collision-checked SHA-1 direct Git packfile/tree -> `DirShard` adapter with repo-scoped incremental `git-map/v1` caching and strict `.git` confinement
- `crates/merklefs-fuse/` — Thin `libfuse 3.18+` low-level bindings (`FUSE-over-io_uring`, `ClassicAsync` off-ring `AsyncFaultPool`, kernel-compliant `FuseIoMode`, refcounted LRU `FUSE_PASSTHROUGH`, atomic per-inode `--rw` `attr_timeout`)
- `crates/merklefs-cli/` — `merklefsd` multi-mount daemon (`SO_PEERCRED` + `SCM_RIGHTS`), `merklefs-casd` CAS server, and `merklefs` control CLI (`ingest-dir`, `index`, `candidates`, `grep`, `mount`, `snapshot`, `clone`, `swap-subtree`)
- `bench/` — Phase 0 (`run_all.sh`) & Phase 1 (`run_phase1_bench.sh`) harnesses, `fio` jobs, C11 `w3_smallfile`, parser, and chart generator
- `usrbio-proto/`, `daemon/`, `client/` — Phase 0 Mini-USRBIO Rust prototype (lock-free SPSC `Ior` + `memfd` `Iov` + `io_uring`)
- `results/` — Reproducible Phase 0 & Phase 1 CSVs, `perf` profiles, and PNG charts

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


