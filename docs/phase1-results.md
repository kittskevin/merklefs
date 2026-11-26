# Phase 1 Live Results: `merklefs` Userspace Core on Linux 6.18

**Date:** 2026-11-26  
**Environment:** Linux `6.18.58.1-microsoft-standard-WSL2` (`CONFIG_FUSE_IO_URING=y`, `CONFIG_FUSE_PASSTHROUGH=y`, `xfs` `reflink=1`), AMD Ryzen 7 7800X3D (8C/16T, 96 MiB L3), `libfuse 3.18.3` + `liburing 2.9`, `fio 3.28`, Rust `1.100.0`.  
**Repro Command:** `BUILD_DIR=/tmp/merklefs-build bash bench/run_phase1_bench.sh results/phase1-wsl2-ram`  
**Raw Artifacts:** [`results/phase1-wsl2-ram/`](../results/phase1-wsl2-ram/)

---

## 1. Apples-to-Apples 16 MiB Bulk I/O: Native XFS vs. `merklefsd` (`--ro` `FUSE_PASSTHROUGH`)

Both Native XFS and `merklefsd` ran on the exact same `16 MiB` file on RAM-backed XFS (`reflink=1`) with full app + daemon `/proc/<pid>/stat` CPU accounting:

| Workload (`16 MiB` file) | Native XFS | `merklefsd` (`FUSE_PASSTHROUGH`) | Ratio | CPU-ms/GiB (Native / `merklefsd`) |
|---|---:|---:|---:|---:|
| **W1** 4K randread `j1` (IOPS / p99 µs) | 484.0k / 111.1 | **448.5k** / 124.4 | **92.7%** | 535.6 / 583.4 |
| **W1** 4K randread `j4` (IOPS / p99 µs) | 797.9k / 276.5 | **763.2k** / 301.1 | **95.7%** | 619.3 / 691.5 |
| **W1** 4K randread `j8` (IOPS / p99 µs) | 318.3k / 1,843 | **317.7k** / 1,843 | **99.8%** | 1,221.8 / 1,283.9 |
| **W2** 1M seq direct (MiB/s) | 11,065 | **11,385** | **102.9%** | 28.7 / 28.8 |
| **W2** 1M seq buffered (MiB/s) | 85,411 | **86,761** | **101.6%** | 47.9 / 47.2 |

- `a1_stats.json` confirms `passthrough_active = true`, `passthrough_opens = 31`, `daemon_opens = 0`, `cached_backing_ids = 1` (all 31 opens reused a single cached `backing_id`).

---

## 2. Chunked 64 MiB File (`16 × 4 MiB` `ExtentShard` over `FUSE-over-io_uring`)

Files `> 16 MiB` use `ExtentShard`s with per-chunk fault-on-read and per-chunk `FICLONE` CoW (no full-file hydration stall on `open()`):

| Workload (`64 MiB` chunked file) | Throughput | p99 Latency | Total CPU-ms/GiB |
|---|---:|---:|---:|
| **W1** 4K randread `j1` | 48,902 IOPS (191 MiB/s) | 880.6 µs | 5,902.8 |
| **W1** 4K randread `j4` | **177,339 IOPS** (693 MiB/s) | 970.8 µs | 6,439.0 |
| **W2** 1M seq direct (4 threads) | **12,355 MiB/s** | 6,324 µs | 391.5 |
| **W2** 1M seq buffered (4 threads) | **46,543 MiB/s** | 125.4 µs | 90.0 |
| **1-chunk partial CoW + `SNAPSHOT`** | **`seal = 0.27 ms`**, `mat = 1.78 ms`, `adv = 0.02 ms` (**2.07 ms total**) | — | `cow_reflinks = 1`, `cow_copies = 0` |

---

## 3. W3 Small-File Storm: Native XFS vs. `merklefsd --ro` vs. `merklefsd --rw`

10,000 files × 8 threads × 3 rounds after `drop_caches`, with full app + daemon `CPU-ms/GiB`:

| Dataset | Native XFS | `merklefsd --ro` (`attr_timeout=60s`) | `merklefsd --rw` (`attr_timeout=0s`) |
|---|---|---|---|
| **10K × 8 KiB** (CAS `io_uring`, no `BACKING_OPEN`) | 321,932 f/s (`p50 4.7 µs`, `1,229 ms/GiB`) | **118,812 f/s** (**36.9%** Native, `p50 60.5 µs`, `8,219 ms/GiB`) | **69,072 f/s** (21.5% Native, `p50 108.7 µs`, `14,164 ms/GiB`) |
| **10K × 2 KiB** (Inline `DirShard`, zero CAS open) | 362,902 f/s (`p50 4.0 µs`, `4,505 ms/GiB`) | **172,896 f/s** (**47.6%** Native, `p50 33.2 µs`, `21,232 ms/GiB`) | **102,635 f/s** (28.3% Native, `p50 71.5 µs`, `38,663 ms/GiB`) |

- **vs. Phase 0 baselines:** On 8 KiB files, `merklefsd --ro` (`118.8k f/s`) beats `libfuse` `passthrough_hp` `io_uring` (`82.8k f/s`) by **+43%** and Classic `/dev/fuse` (`31.5k f/s`) by **3.8×**; inline `≤ 4 KiB` files reach **172.9k f/s (47.6% of bare Native XFS — 5.5× Classic FUSE)** with zero kernel code.
- **`--rw` insight:** The `--ro` → `--rw` drop (`118.8k → 69.1k`) is purely `attr_timeout = 0s` forcing extra `getattr` calls on unmodified base files. Giving immutable `BaseFile`s on `--rw` mounts `attr_timeout = 60s` (invalidated explicitly on CoW) is a straightforward future win to recover `--ro` W3 speed on `--rw` mounts.

---

## 4. Writable `--rw` CoW Throughput (XFS `FICLONE` + Daemon `FUSE-over-io_uring`)

Writes route through daemon-managed `FOPEN_DIRECT_IO` over `FUSE-over-io_uring` to guarantee 100% point-in-time `SNAPSHOT` coherence (no unmonitored kernel passthrough writes):

| Workload (`16 MiB` CoW file, 4 threads) | Throughput | p99 Latency | Total CPU-ms/GiB | CoW Accounting |
|---|---:|---:|---:|---|
| **4K randwrite `j4`** | **191,673 IOPS** (749 MiB/s) | 1,303 µs | 3,168.6 | `cow_reflinks = 2`, `cow_copies = 0` |
| **1M seqwrite `j4`** | **5,134 MiB/s** (5.1 GiB/s) | 19,268 µs | 675.1 | O(1) XFS `FICLONE` confirmed |

---

## 5. `SNAPSHOT` on 100,000-File Tree: RAM XFS (`--no-fsync`) vs. Durable NVMe (`fsync`)

Modifying 10 files inside a 100,000-file (100-subdir) tree:

| Backing Tier & Dirty Workload | **Seal Pause** (Sandbox Stopped) | Async Materialize (CAS + Prolly) | Atomic `ADVANCE_BASE` | Total End-to-End |
|---|---:|---:|---:|---:|
| **RAM XFS** (`reflink=1`, `--no-fsync`) — 10× inline edits | **0.81 ms** | 8.92 ms | 0.11 ms | **9.84 ms** |
| **RAM XFS** (`reflink=1`, `--no-fsync`) — 10× 64 KiB blobs | **1.36 ms** | 9.83 ms | 0.10 ms | **11.30 ms** |
| **NVMe `ext4`** (**FULL durable `fdatasync` + dir `fsync`**) — 10× inline edits | **0.24 ms** | 244.00 ms | 0.13 ms | **244.37 ms** |
| **NVMe `ext4`** (**FULL durable `fdatasync` + dir `fsync`**) — 10× 64 KiB blobs | **0.34 ms** | 275.21 ms | 0.18 ms | **275.73 ms** |

- **XFS `FICLONE` proof:** `a5_snap_stats.json` records **`cow_reflinks = 20`, `cow_copies = 0`** across the 10 blob CoWs + 10 seal-time private clones.
- **3-phase async payoff:** Even when full durable NVMe `fsync`s take ~244–275 ms on WSL2's VHDX, moving `fsync` out of the mount lock keeps the **sandbox seal pause at `0.24–0.34 ms`**!

---

## 6. 50× Simultaneous O(1) `CLONE` & `VmRSS` Memory Footprint

Mounting **50 concurrent sandboxes** of the 100,000-file snapshot inside a single `merklefsd`:
- **Mount latency:** **`860 ms` total (`17.2 ms / sandbox`)**
- **Shared Shard Cache:** `807` shards (`54.2 MiB` total, shared 1× across all 50 mounts)
- **Daemon `VmRSS` delta:** `88.1 MiB → 125.9 MiB` (**`+37.8 MiB` for 50 live FUSE mounts = `~774 KiB` per sandbox**, dominated by per-mount `libfuse` `io_uring` ring buffers rather than duplicated metadata).

---

## 7. Correctness Verification Summary

All 19 workspace tests pass with zero compiler warnings (`cargo test --workspace` on WSL2 Linux `6.18.58.1`), including live Linux 6.18 FUSE release-gate tests for held-RO + concurrent-RW CoW (`0` `EIO`), open-unlinked orphans, `rm -rf` pagination, `st_ino` preservation across `SNAPSHOT`/`ADVANCE_BASE`, `O_WRONLY` open on chunked files, O(1) `CLONE`, and live `SWAP_SUBTREE`.

