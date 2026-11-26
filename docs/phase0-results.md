# Phase 0 Results & Architectural Assessment: Linux 6.18 FUSE Fast Paths

**Date:** 2026-11-25  
**Environment:** Linux `6.18.58.1-microsoft-standard-WSL2` (`CONFIG_FUSE_FS=y`, `CONFIG_FUSE_IO_URING=y`, `CONFIG_FUSE_PASSTHROUGH=y`, `CONFIG_PERF_EVENTS=y`), AMD Ryzen 7 7800X3D (8 physical cores / 16 SMT threads), 7.8 GiB RAM, `libfuse 3.18.3` + `liburing 2.9`, `fio 3.28`, Rust `1.100.0`.  
**Backing Tier:** RAM-backed loop `ext4` (`tmpfs` → `mkfs.ext4 -O ^has_journal -E lazy_itable_init=0` → `mount -o loop,noatime`), eliminating physical disk variance while preserving full `O_DIRECT` and `FUSE_PASSTHROUGH` parity across all six modes.  
**Raw Artifacts:** [`results/wsl2-ram/summary.csv`](../results/wsl2-ram/summary.csv), [`results/wsl2-ram/perf/`](../results/wsl2-ram/perf/), [`results/wsl2-ram/charts/`](../results/wsl2-ram/charts/).

---

## Executive Summary (Plain English)

### What We Learned
1. **Classic `/dev/fuse` hits a traffic jam under concurrency.** Every request contends on one shared kernel queue lock. Adding threads doesn't scale throughput—it flatlines around ~100k IOPS while burning up to **43× more CPU** than native disk access just waiting on that lock.
2. **`FUSE_PASSTHROUGH` makes reading cached files essentially native speed.** Once a file is downloaded into local storage (our CAS), the kernel reads it directly instead of bouncing bytes through our userspace daemon, reaching **~90–100% of native speed and CPU efficiency** for both random 4 KiB reads and 1 MiB sequential streams. Reading file data is already solved in userspace.
3. **Opening thousands of tiny files is the real bottleneck left.** On 10,000 × 8 KiB open+read+close storms (like `rg`, `git status`, or an agent scanning a repo), `FUSE_PASSTHROUGH` is still **~7.8× slower than native** because every `open()` and `close()` still crosses into userspace to wire up the backing file. Turning on **FUSE-over-`io_uring`** (per-CPU rings instead of one global lock) speeds this up **2.6×** and cuts CPU **4.8×**, leaving a **3.8× gap** vs. native. Crucially, for tiny files read just once, setting up `FUSE_PASSTHROUGH` actually costs *more* than returning the 8 KiB payload directly over `io_uring` (~6% slower).
4. **Shared-memory bypass (Mini-USRBIO / DeepSeek 3FS style) reaches ~90–99% of native IOPS without FUSE on the data path** (and 54 GiB/s buffered), but requires custom client SDK integration—standard POSIX tools (`git`, `cargo`, `gcc`) cannot use it transparently.

### What This Means for Building `merklefs`
- **Do not write a Linux kernel module yet.** Modern Linux (6.14+) already gives us native-speed data reads in safe Rust via `FUSE_PASSTHROUGH` + `FUSE-over-io_uring`.
- **Phase 1 design rule (hybrid fast path):**
  - Run the daemon on **FUSE-over-`io_uring`** so metadata and `open()`/`close()` scale across CPUs at low CPU cost.
  - Attach **`FUSE_PASSTHROUGH`** selectively—only for larger files (e.g., `> 16–32 KiB`) or with cached per-inode `backing_id` reuse—so one-shot tiny files don't pay the per-open ioctl setup tax.
- **Clear bar for Phase 2 (FUSE-BPF or kernel `merklefs`):** Only move directory lookup and `open()` into the kernel if profiling real agent workloads (`rg`, `git`, builds) against Phase 1 shows that the remaining **3.8× small-file open gap** or cross-mount metadata RAM duplication is an actual end-to-end bottleneck.

---

## 1. Benchmark Matrix Results

| Workload | Native (`ext4`) | Classic `/dev/fuse` | FUSE-over-`io_uring` | `FUSE_PASSTHROUGH` | `io_uring` + Passthrough | Mini-USRBIO (Rust) |
|---|---:|---:|---:|---:|---:|---:|
| **W1** 4K randread `j1` (IOPS / p99 µs / ms/GiB) | **429.5k** / 123 / 591 | 110.9k / 436 / 13,735 | 35.1k / 1,499 / 5,124 | 409.4k / 136 / 629 | **427.4k** / 132 / 606 | 423.8k / 135 / 1,344 |
| **W1** 4K randread `j4` (IOPS / p99 µs / ms/GiB) | **659.1k** / 309 / 600 | 103.4k / 1,843 / 25,854 | 91.5k / 2,179 / 8,295 | 584.5k / 391 / 704 | **615.1k** / 358 / 671 | 593.1k / 427 / 2,381 |
| **W1** 4K randread `j8` (IOPS / p99 µs / ms/GiB) | **296.0k** / 1,942 / 1,235 | 98.8k / 3,883 / 27,458 | 100.1k / 3,785 / 10,740 | 278.8k / 2,073 / 1,359 | **292.4k** / 1,958 / 1,295 | 262.6k / 2,318 / 6,003 |
| **W1** 4K randread `j16` (IOPS / p99 µs / ms/GiB) | **222.9k** / 4,620 / 1,612 | 99.1k / 7,504 / 28,097 | 103.3k / 7,045 / 10,818 | 211.9k / 5,079 / 1,814 | **227.6k** / 4,424 / 1,629 | 190.9k / 6,514 / 8,742 |
| **W2** 1M seq direct (MiB/s / ms/GiB) | **10,416** / 27.7 | 9,372 / 306.6 | 8,522 / 249.2 | **10,517** / 27.3 | **11,411** / 27.4 | 10,003 / 168.6 |
| **W2** 1M seq buffered (MiB/s / ms/GiB) | **38,394** / 106.7 | 35,010 / 124.4 | 35,711 / 120.9 | **41,776** / 98.0 | **38,800** / 105.5 | **53,971** / 138.7 |
| **W3** 10K × 8K storm (files/s / p50 µs / ms/GiB) | **314.2k** / 5.0 / 1,295 | 31.5k / 162.2 / 37,978 | **82.8k** / 38.8 / 7,863 | 40.4k / 137.1 / 28,244 | 77.6k / 44.8 / 7,387 | — |

### Charts

![W1 4 KiB Random Read IOPS Scaling](../results/wsl2-ram/charts/ram_w1_4k_iops_scaling.png)
![W1 p99 Latency and W2 CPU Cost](../results/wsl2-ram/charts/ram_w1_w2_latency_cpu.png)
![W3 Small-File Open+Read Storm](../results/wsl2-ram/charts/ram_w3_smallfile_storm.png)

*(Hardware note: the host Ryzen 7 7800X3D has 8 physical cores / 16 SMT threads. All fast modes peak at `j4`—4 client threads + 4 kernel/daemon workers on 8 physical cores—and drop at `j8`/`j16` due to SMT oversubscription and `loop0` tag contention.)*

---

## 2. `perf` Kernel Hotspot Breakdown (W1 `j8`, `cpu-clock`)

| Mode | Idle (`pv_native_safe_halt`) | Spinlock Contention (`__pv_queued_spin_lock_slowpath`) | Primary Hotspot / Bottleneck |
|---|---:|---:|---|
| **Native** | 78.63% | 0.00% | `loop0` / `ext4` block-layer completion |
| **Classic `/dev/fuse`** | 41.03% | **31.72%** (`16.34% fio` + `15.38% fuse_worker`) | Global `/dev/fuse` queue spinlock wall |
| **FUSE-over-`io_uring`** | 72.83% | 4.32% (`fio` only; `fuse_worker` = **0.00%**) | Per-CPU `io_uring` queue eliminates daemon lock contention; cuts CPU-ms/GiB **2.5×** on W1 and **4.8×** on W3 |
| **`FUSE_PASSTHROUGH`** | 78.10% | **0.00%** | Virtually indistinguishable from Native on data reads |
| **`io_uring` + Passthrough** | 78.13% | **0.00%** | Matches Native on W1/W2 while routing metadata over `io_uring` |
| **Mini-USRBIO** | 54.14% | **0.00%** | Zero lock contention; `15.15%` in `__schedule` from adaptive `yield_now()` under 8+8=16 thread oversubscription |

---

## 3. Key Findings

1. **Classic `/dev/fuse` hits a hard global spinlock wall (~100–111k IOPS):**
   - Regardless of thread count (`j1`–`j16`), throughput never scales past `111k IOPS`, while CPU cost explodes to **25.9k–28.1k CPU-ms/GiB** (**43× Native** at `j4`). `perf` confirms **31.7% of all 16-CPU cycles** are lost spinning in `__pv_queued_spin_lock_slowpath`.
2. **`FUSE_PASSTHROUGH` completely solves bulk data reads for locally hydrated files:**
   - At `j1`–`j16`, `io_uring + Passthrough` achieves **93–102% of Native IOPS** (`615.1k` vs `659.1k` at `j4`), **~1× Native CPU-ms/GiB** on W1 (`606–671` vs `591–600`) and W2 direct (`27.4` vs `27.7`), and **0% spinlock contention**.
   - **Takeaway:** `merklefs` does **not** need a custom kernel driver to achieve native data throughput on hydrated CAS blobs.
3. **W3 (10,000 × 8 KiB small-file open+read storm) is the real remaining FUSE bottleneck:**
   - **Native:** `314.2k files/s` (`p50 5.0 µs`, `1,295 ms/GiB`)
   - **Classic `/dev/fuse`:** `31.5k files/s` (**10.0× slower**, `37,978 ms/GiB` — **29× CPU**)
   - **`FUSE_PASSTHROUGH`:** `40.4k files/s` (**7.8× slower**, `28,244 ms/GiB`) — every `open()` + `FUSE_DEV_IOC_BACKING_OPEN` ioctl + `release()` still round-trips to userspace.
   - **FUSE-over-`io_uring`:** `82.8k files/s` (**2.6× faster than Classic**, **4.8× less CPU**), yet **still 3.8× slower than Native**.
   - **`io_uring` + Passthrough:** `77.6k files/s` — **6.4% slower than pure `io_uring`** on single-read 8 KiB files because per-open `BACKING_OPEN`/`BACKING_CLOSE` ioctl overhead exceeds a single 8 KiB `io_uring` read.
4. **Mini-USRBIO validates the 3FS zero-copy ring pattern:**
   - With one lock-free SPSC `Ior` ring + `memfd` `Iov` buffer per thread and backend `io_uring` (`IORING_OP_READ`), Mini-USRBIO achieves **98.7% of Native at `j1`** (`423.8k` vs `429.5k`), **90.0% at `j4`** (`593.1k` vs `659.1k`), **10.0 GiB/s direct**, and **54.0 GiB/s buffered** (`iodepth=4` async vs `psync iodepth=1`).
   - Initial `perf` profiling caught **49.9% total CPU** burned in tight client `spin_loop()` polling at 8+8=16 threads; adding adaptive `spin_loop → yield_now → 20 µs sleep` backoff cut W2 direct CPU-ms/GiB **2.8×** (`442 → 158 ms/GiB`) and W1 `j8` CPU **1.7×** (`10,395 → 6,003 ms/GiB`).

---

## 4. Benchmarking Traps Caught & Fixed

Documented here so future runs remain strictly apples-to-apples:

1. **`fio` `iodepth_batch_submit=1` default:** Without `iodepth_batch_submit=16`, `fio` issued one `io_uring_enter` syscall per 4 KiB read, artificially capping Native at `153k` (`j1`) / `332k` (`j4`) and making batched Mini-USRBIO appear faster than Native. Fixing batch submission restored Native to `430k` (`j1`) / `659k` (`j4`).
2. **`fio` `invalidate=1` default on W2 buffered:** `fio` invokes `posix_fadvise(POSIX_FADV_DONTNEED)` on open/wrap by default, evicting Native `ext4` page cache (`7.4 GiB/s`) while FUSE did not forward `fadvise` to the backing inode (`39.6 GiB/s`). Setting `invalidate=0` put Native (`38.4 GiB/s`) and FUSE (`35.0–41.8 GiB/s`) on equal warm page-cache footing.
3. **Subshell mount-state loss in `run_all.sh`:** Calling `setup_ram_tier` inside `$(...)` dropped `RAM_TMPFS_MNT`/`RAM_LOOP_MNT` before `trap cleanup_all`, stacking duplicate `tmpfs` + `loop` mounts across runs. Running `setup_ram_tier` in the main shell and cleaning pre-existing mounts fixed it.
4. **Background `ext4lazyinit` + Hyper-V `hv_qlock_wait`:** Formatting the loop image without `-E lazy_itable_init=0` triggered background kernel inode-table zeroing during early modes, causing 20–150 ms tail stalls. Adding `-E lazy_itable_init=0` eliminated the stalls completely.

---

## 5. Architectural Implications for `merklefs`

These measurements directly refine [`docs/design.md`](design.md) §9:

- **Phase 1 (Rust Userspace Daemon):**
  1. **Run `FUSE-over-io_uring` + selective `FUSE_PASSTHROUGH`:**
     - Attach `FOPEN_PASSTHROUGH` for hydrated CAS blobs above a size threshold (e.g., `> 16–32 KiB`) or cache `backing_id` per inode across `open()`/`release()` cycles rather than issuing `FUSE_DEV_IOC_BACKING_OPEN`/`CLOSE` per open.
     - Serve tiny single-read files (`≤ 16 KiB`) directly over `FUSE-over-io_uring` (or inline small payloads in canonical shards) to avoid the `6–15%` backing-fd ioctl penalty measured on W3.
  2. **Prioritize the canonical binary shard format, shared NVMe CAS, and in-daemon CoW Delta Map (`SNAPSHOT`, `SWAP_SUBTREE`)** in safe Rust first—data-path throughput is already at native speed via `FUSE_PASSTHROUGH`.
- **Phase 2 (FUSE-BPF or Kernel `merklefs` Module):**
  - Clear go/no-go gate: invest in an in-kernel lookup/open fast path **only if** profiling real agent workloads (`rg`, `git status`, `cargo check`, `pytest`) against the Phase 1 daemon confirms that the remaining **3.8× W3 small-file open+read gap** (`82.8k` vs `314.2k files/s`) or cross-mount metadata RAM footprint is the dominant end-to-end bottleneck.
