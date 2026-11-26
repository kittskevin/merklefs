# Phase 1 Live Results: `merklefs` Userspace Core on Linux 6.18

**Date:** 2026-11-26  
**Environment:** Linux `6.18.58.1-microsoft-standard-WSL2` (`CONFIG_FUSE_IO_URING=y`, `CONFIG_FUSE_PASSTHROUGH=y`), AMD Ryzen 7 7800X3D (8C/16T), `libfuse 3.18.3` + `liburing 2.9`, Rust `1.100.0`, RAM-backed loop `ext4` (`-E lazy_itable_init=0 -N 250000`).  
**Repro Command:** `BUILD_DIR=/tmp/merklefs-build bash bench/run_phase1_bench.sh results/phase1-wsl2-ram`  
**Raw Artifacts:** [`results/phase1-wsl2-ram/`](../results/phase1-wsl2-ram/)

---

## Live Benchmark Results vs. Phase 1 Acceptance Targets

| Benchmark | Phase 1 Target | Measured `merklefsd` Result | Takeaway |
|---|---:|---:|---|
| **W1** 4K randread `j1` (direct=1, iodepth=32) | ≥ 90% Native (`429.5k`) | **`464,740 IOPS`** (`1,815 MiB/s`, `p99 111.1 µs`) | Full native-speed `FUSE_PASSTHROUGH` on hydrated CAS blobs |
| **W1** 4K randread `j4` (direct=1, iodepth=32) | ≥ 90% Native (`659.1k`) | **`769,277 IOPS`** (`3,005 MiB/s`, `p99 309.2 µs`) | **7.4×** Phase 0 Classic `/dev/fuse` (`103.4k`) |
| **W1** 4K randread `j8` (direct=1, iodepth=32) | ≥ 90% Native (`296.0k`) | **`305,908 IOPS`** (`1,195 MiB/s`, `p99 1,876 µs`) | Matches Native with zero global lock wall |
| **W2** 1M seq direct (4 threads) | ≥ 90% Native (`10,416`) | **`12,578 MiB/s`** (12.6 GiB/s) | Native direct I/O bandwidth via `FUSE_PASSTHROUGH` |
| **W2** 1M seq buffered (4 threads) | ≥ 90% Native (`38,394`) | **`107,030 MiB/s`** *(16 MiB file hot in L3/page cache)* | Direct kernel page-cache hits across mounts |
| **W3** 10,000 × 8 KiB small CAS files (8 threads) | ≥ Phase 0 `fuse-uring` (`82.8k`) | **`122,232 files/s`** (`p50 57.9 µs`, `p99 126.8 µs`) | **+48% faster** than `libfuse` `passthrough_hp` (`82.8k`) by skipping `BACKING_OPEN` for `≤ 16 KiB` and serving metadata from in-RAM binary `DirShard`s |
| **W3-inline** 10,000 × 2 KiB inline `DirShard` files | Measure inline speedup | **`159,123 files/s`** (`p50 35.5 µs`, `p99 162.0 µs`) | **+92% faster** than `passthrough_hp` (`82.8k`), **5.0× Classic FUSE**, zero CAS `open()` calls — closes the W3 Native gap from 3.8× to **~2.0×** purely in userspace |
| **`SNAPSHOT`** (10 modified files in **100,000-file tree**) | Seal `< 1 ms`, Total `< 20 ms` | **Seal `0.26 ms`**, Materialize `10.29 ms`, Advance `0.09 ms` (**Total `10.64 ms`**) | Sub-millisecond sandbox pause + O(changed files) Prolly path-copying |
| **50× simultaneous O(1) `CLONE`** (100,000-file tree) | `< 50 ms`/mount, shared cache | **`847 ms` total (`16.9 ms`/mount)**, `782` shared shards (`53.6 MiB` total across all 50 mounts) | One shared Shard Cache footprint across all 50 active sandboxes |

---

## Correctness Verification Summary

All 19 workspace tests pass with zero compiler warnings (`cargo test --workspace` on WSL2 Linux `6.18.58.1`):
- **`merklefs-format` (6/6):** 50,000-entry multi-level Prolly directory lookup + streaming cursor, negative lookup before first separator (`idx == 0`), edit-local canonical update matching full rebuild, non-UTF-8 raw byte names, sparse `ExtentShard` holes, and full negative validator suite.
- **`merklefs-cas` (4/4):** 64-thread single-flight coalescing (1 remote fetch), leader panic/cancellation wakeups without deadlock, non-cached transient errors, crash-safe `RENAME_NOREPLACE` + corrupt impostor replacement + startup `tmp/` sweep, local-only vs. evictable GC pin safety, and background `Prehydrator`.
- **`merklefs-fs` / `merklefs-delta` (6/6):** `ingest_dir` → mount → CoW `st_ino` preservation across `SNAPSHOT`/`ADVANCE_BASE`, post-seal write isolation, open-unlinked orphan non-resurrection, opaque `mkdir` after `rmdir`, O(1) dir rename + cycle rejection, pinned `readdir` pagination under mutation, 20 MiB sparse chunked per-chunk CoW, and a 250-step randomized differential test against an in-memory reference tree.
- **`merklefs-fuse` (1/1 live kernel E2E):** Real Linux 6.18 FUSE-over-`io_uring` + `FUSE_PASSTHROUGH` mount verifying held RO passthrough fd + concurrent `O_RDWR` write (zero `EIO`), open-unlinked orphan write, `rm -rf` over 60 files, live `SNAPSHOT` + `st_ino` stability + O(1) `CLONE` mount, and live `SWAP_SUBTREE` with off-thread `notify_inval_entry`.
- **`usrbio-proto` (2/2):** SPSC ring wrap-around stress + `memfd`/`SCM_RIGHTS` roundtrip.
