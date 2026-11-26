# merklefs

A format-agnostic, shard-addressed Merkle virtual filesystem with an in-driver Copy-on-Write delta map, O(changed files) snapshotting, and atomic subtree swaps—built for ephemeral AI agent sandboxes, large monorepos, and multi-hundred-GB artifact trees.

## Architecture Call (v0.1)

- **Narrow-waist ABI:** Canonical sorted binary directory shards (`shard_id`) + content-addressed blobs (`content_id`). Format adapters (Git, artifact manifests, OCI) stay in userspace.
- **VM-friendly trust boundary:** Transport-agnostic CAS RPC trait (`GET_SHARD`, `GET_BLOB`, `PUT_BLOB`)—local direct for containers/dev, `virtio-vsock`/TCP for Firecracker and Kata microVMs (no `virtiofs` host-path attack surface).
- **In-sandbox fast path:** Guest-side FUSE-over-`io_uring` + `FUSE_PASSTHROUGH` onto local scratch, with a CoW Delta Map (`FICLONE` reflinks) for O(changed files) per-turn snapshots and O(1) clones.

## Docs

- [Architecture & Design Doc](docs/design.md)
- [Unified Sandbox Storage Stack (CAS, `merklefs`, `ublk`, Runtimes)](docs/sandbox-storage-stack.md)
- [Phase 0: Linux FUSE Fast Paths Benchmark Plan](docs/benchmark-plan.md)
- [Phase 0: Results & Architectural Assessment](docs/phase0-results.md)
- [Phase 1: Userspace Core Design Spec](docs/phase1-design.md)
- [Phase 1: Live Benchmark Results](docs/phase1-results.md)
- [Track 1: Transport-Agnostic CAS RPC & Async Faulting Design](docs/track1-cas-rpc-design.md)
- [Track 2: Content-Addressed Trigram Search (`merklefs grep` & `merklefs candidates`)](docs/track2-trigram-index-design.md)

## Repository Layout

- `crates/merklefs-format/` — Frozen canonical binary `DirShard`, content-defined multi-level Prolly tree, `ExtentShard`, streaming BLAKE3, strict zero-copy validator
- `crates/merklefs-cas/` — Shared local NVMe CAS (`RENAME_NOREPLACE` + dir `fsync`), 16-way sharded LRU shard cache, detached single-flight `ObjectFetcher` returning pinned `CasFd`, GC pinning, `Prehydrator`, trusted sidecar trigram index store
- `crates/merklefs-cas-rpc/` — `MKR1` binary framed streaming CAS RPC over Unix/TCP/`AF_VSOCK` (`OP_GET_META`, `OP_GET_BLOB`, `OP_GET_INDEX`, `OP_HAS_OBJECTS`, closure-checked `OP_PUT_*`, principal-scoped `OP_PIN_ROOT`)
- `crates/merklefs-delta/` — Per-mount CoW Delta Map, scratch manager (`FICLONE`), immutable `FrozenLayer`, and atomic `RebasePlan`
- `crates/merklefs-fs/` — Portable multi-mount VFS engine, 3-phase `SNAPSHOT`/`ADVANCE_BASE` materializer, `SWAP_SUBTREE`, lock-free `OverlayTree` search snapshots, local-dir ingester, differential test suite
- `crates/merklefs-index/` — Content-addressed `MKTG` v1 trigram index builder/validator, sound `regex-syntax` query planner + multiline verifier, Merkle-diff post-`SNAPSHOT` reuse, and Delta-Map-aware `SearchEngine`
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


