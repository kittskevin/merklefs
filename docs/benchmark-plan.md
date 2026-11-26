# Project Plan: Linux FUSE Fast Paths Benchmark (`fuse-fastpath-bench`)

**Goal:** Build a compact, reproducible benchmark and prototype repo on Linux 6.14+ that reproduces the classic `/dev/fuse` performance wall (global queue spinlock + kernel/user copies) and measures all three modern fast paths side by side:

1. **Native filesystem** (`tmpfs` / local NVMe) — theoretical ceiling
2. **Classic `/dev/fuse`** — baseline
3. **Kernel FUSE-over-`io_uring`** *(Linux 6.14+, `libfuse 3.17+`)* — transparent per-CPU ring queues
4. **FUSE Passthrough** *(Linux 6.9+, `FUSE_DEV_IOC_BACKING_OPEN`)* — native fast path for locally cached files (Linux equivalent of Windows ProjFS hydration)
5. **Mini USRBIO in Rust** *(3FS pattern)* — FUSE for metadata + shared-memory lock-free ring (`Ior`) & buffer (`Iov`) bypassing the kernel on the data path

**Timebox:** 2 weekends (~16–20 hours total).  
**Target output:** Public GitHub repo with reproducible scripts, `fio` latency/IOPS/bandwidth charts, `perf` flamegraph findings, and a concise architectural write-up ("When to use which").

---

## Why This Project (Interview Leverage)

- **Baseten (Agent Drive / Storage Systems):** Directly proves hands-on fluency with Linux VFS, FUSE internals, page cache, `FUSE_PASSTHROUGH`, `io_uring`, `perf`, and small-file agent-workspace access patterns.
- **Google (AI Storage Infrastructure / Performance TI):** Demonstrates empirical profiling (`fio` + `perf`), eliminating I/O and lock-contention bottlenecks, and understanding DeepSeek 3FS / `gcsfuse` / modern Linux storage paths.
- **Direct reuse:** Learnings and passthrough wiring port straight into **`projgit`** for cached Git blobs.

---

## Day 0: Environment Setup (~1–2 hours)

Use a real **Linux 6.14+ VM** rather than default WSL2 so you get full `perf` hardware/software counters, `CONFIG_FUSE_IO_URING=y`, and `CONFIG_FUSE_PASSTHROUGH=y`.

- **VM:** Ubuntu 25.04+ or Fedora 42+ on Hyper-V (or QEMU/KVM) with **8+ vCPUs**, **16 GB RAM**, and a local virtual NVMe disk.
- **Verify kernel & features:**
  ```bash
  uname -r                                            # must be >= 6.14
  grep -E 'FUSE_PASSTHROUGH|FUSE_IO_URING' /boot/config-$(uname -r)
  ```
- **Install toolchain:**
  - `libfuse 3.17+` (build from source if distro package is older—need `passthrough_hp` with `--enable-io-uring` and `--passthrough` support)
  - `fio`, `linux-tools` (`perf`), `bpftrace` (optional), `python3` + `matplotlib` (for charts)
  - Rust stable toolchain (`cargo`, `rustup`)
- **Two backing tiers:**
  - **`tmpfs` (`/mnt/backing-tmpfs`):** Eliminates disk variance so benchmarks isolate pure FUSE / kernel-transition / lock-contention / copy overhead.
  - **Local ext4 on NVMe (`/mnt/backing-nvme`):** Tests realistic page-cache behavior, `O_DIRECT`, and `fsync` semantics.

---

## Fixed Benchmark Matrix (Same Across All 5 Modes)

Keep workloads identical so every chart is apples-to-apples:

| Workload | `fio` / Harness Parameters | What It Exposes |
|---|---|---|
| **W1: 4 KiB Random Reads (IOPS scaling)** | `bs=4k`, `rw=randread`, `direct=1`, `iodepth=32`, sweep `numjobs=1, 4, 8, 16` | Classic `/dev/fuse` global spinlock wall vs. per-CPU `io_uring` rings vs. USRBIO lock-free rings |
| **W2: 1 MiB Sequential Reads (Bandwidth)** | `bs=1m`, `rw=read`, both `direct=1` and buffered (`direct=0`), `numjobs=4` | Kernel↔userspace memory-copy cost and page-cache behavior |
| **W3: Small-File Open+Read Storm** | 10,000 × 8 KiB files (simulating monorepo / agent context reads), 8 threads | `open()` / metadata overhead vs. `FUSE_PASSTHROUGH` wiring cost |

**Metrics to record per run:**
- Throughput (IOPS and MiB/s)
- Latency: p50, p95, p99 (microseconds)
- CPU usage (app CPU + daemon CPU + kernel CPU, normalized to CPU-ms per GiB)
- `perf record -g` profile on W1 (`numjobs=8`) and W2 to capture exact top kernel hotspots (e.g., spinlock contention, `copy_to_user`, `fuse_dev_do_read`).

---

## Weekend 1: Baseline + Kernel Fast Paths (~8–10 hours)

### Milestone 1.1 — Harness & Native Baseline (2 hrs)
- Create repo layout:
  ```text
  fuse-fastpath-bench/
  ├── bench/          # fio job files, run_all.sh, plot.py
  ├── daemon/         # Rust FUSE + Mini-USRBIO daemon (Weekend 2)
  ├── client/         # Rust USRBIO client + bench driver (Weekend 2)
  ├── results/        # CSVs, perf summaries, generated PNG charts
  └── README.md       # Architecture write-up & trade-offs
  ```
- Run W1, W2, W3 directly on `tmpfs` and `ext4` to establish the native ceiling.

### Milestone 1.2 — Classic `/dev/fuse` Baseline (2 hrs)
- Mount the backing directory using `libfuse 3.17+` `passthrough_hp` in standard `/dev/fuse` mode (disable passthrough & io_uring).
- Run W1–W3 and capture `perf` on W1 at `numjobs=1` vs. `numjobs=8`.
- **Expected observation:** IOPS plateaus as threads scale; `perf` shows heavy time in FUSE queue lock acquisition and kernel↔user data copies.

### Milestone 1.3 — Kernel FUSE-over-`io_uring` (2–3 hrs)
- Re-mount with `libfuse 3.17+` kernel FUSE-over-`io_uring` enabled (`--io-uring` / verify via sysfs or `/sys/fs/fuse/connections/` and `perf` symbols showing `fuse_uring_*`).
- Re-run W1–W3 and capture `perf`.
- **Expected observation:** Significant jump in multi-threaded 4 KiB IOPS and lower CPU/GiB as per-CPU queues eliminate the global spinlock; still 100% transparent to unmodified `fio`.

### Milestone 1.4 — FUSE Passthrough (2–3 hrs)
- Re-mount with `FUSE_PASSTHROUGH` enabled (`CAP_SYS_ADMIN`, `FUSE_DEV_IOC_BACKING_OPEN` + `FOPEN_PASSTHROUGH`).
- Re-run W1–W3 and compare **W1/W2** (big wins—near-native speed!) against **W3** (small-file open+read storm, where `OPEN` + `BACKING_OPEN` ioctl per file still traverses userspace).
- Document the practical constraints observed: `CAP_SYS_ADMIN`, `open()`-time decision (why it fits hydrated small/medium files, not huge sparse range-read files), and cache-coherency restrictions.

---

## Weekend 2: Mini USRBIO in Rust + Write-Up (~8–10 hours)

### Milestone 2.1 — Minimal Rust FUSE Daemon for Metadata (2 hrs)
- Build a clean Rust daemon (using `fuser` or `libfuse3` bindings) exposing the backing directory read-only over FUSE (`lookup`, `getattr`, `readdir`, `open`, `release`).
- Add a Unix domain socket (`/run/mini-usrbio.sock`) for the out-of-band USRBIO handshake.

### Milestone 2.2 — Shared-Memory Data Path (`Ior` + `Iov`) (3–4 hrs)
Model directly after DeepSeek 3FS's `USRBIO` design:
- **Setup handshake (over Unix socket with `SCM_RIGHTS`):**
  1. Client allocates two `memfd_create` shared-memory regions and passes their fds to the daemon:
     - **`Iov`:** Contiguous zero-copy data buffer (e.g., 64 MiB), sliced into slots by offset/length.
     - **`Ior`:** Lock-free SPSC ring buffer (Submission Queue + Completion Queue) using cache-line-padded `AtomicU32` head/tail indices (`Acquire`/`Release` ordering).
  2. Client opens a file normally via FUSE (`open("/mnt/fuse/file")`), gets inode/path identity, and registers it once with the daemon to obtain a `file_id`.
- **Data path (zero kernel FUSE hops):**
  1. Client pushes a batch of read descriptors `(file_id, file_offset, len, iov_offset)` into the `Ior` SQ and bumps `sq_tail` (with optional `eventfd` wakeup when idle, or spin-poll for peak IOPS).
  2. Daemon worker thread pops a batch from `Ior` SQ, issues batched async reads against the backing file (via `pread` thread pool or backend `io_uring` `IORING_OP_READ` straight into the `Iov` memory!), and posts completions into `Ior` CQ.
  3. Client reads bytes straight out of `Iov`—zero extra copies between client and daemon.

### Milestone 2.3 — Benchmark & `perf` Comparison (2 hrs)
- Write a Rust benchmark client replicating **W1** (4 KiB random reads, `iodepth=32`, 1/4/8/16 threads—one ring per thread, matching 3FS's recommendation) and **W2** (1 MiB sequential reads).
- Generate comparison charts across all 5 modes (`bench/plot.py`):
  1. **4 KiB IOPS vs. Thread Count** (the money chart showing `/dev/fuse` flatlining while `io_uring`, Passthrough, and USRBIO scale)
  2. **p99 Latency & CPU-ms/GiB** across modes
  3. **Small-file Open+Read Storm (W3)** showing metadata cost

### Milestone 2.4 — README & Architectural Synthesis (1–2 hrs)
Write a sharp, engineer-to-engineer `README.md` (no fluff):
- Hardware/kernel specs + exact repro commands
- The 3 charts + `perf` hotspot breakdown
- **"When to use which" decision table:**
  - Unmodified apps + remote/sparse files → **FUSE-over-`io_uring`**
  - Unmodified apps + locally hydrated cache files (source repos, `projgit`, agent workspaces) → **FUSE Passthrough**
  - Custom AI dataloaders / checkpoint writers / RDMA zero-copy → **USRBIO**
  - Short note connecting to `gcsfuse`, `Mountpoint for S3`, `JuiceFS`, and `DeepSeek 3FS`.

---

## Optional Follow-Ons (Only After Interviews / If Time Remains)

1. **Port `FUSE_PASSTHROUGH` into `projgit`:** Once a Git blob is hydrated into the local cache, serve it via `FOPEN_PASSTHROUGH` and benchmark `cargo build` / `rg` speed.
2. **Swap backend to Soft-RoCE (`rdma_rxe`):** Register the `Iov` memory region with `ibv_reg_mr()` and pull blocks over software RDMA from a second network namespace—connecting directly to Lustre LNet and 3FS's InfiniBand path.
