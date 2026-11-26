# Architecture Notes: Unified Agent Sandbox Storage Stack (CAS, `merklefs`, `ublk`)

**Date:** 2026-11-25  
**Companion docs:** [`design.md`](design.md), [`benchmark-plan.md`](benchmark-plan.md)

---

## 1. Core Lessons from Modern AI & HPC Storage

Synthesizing Lustre/LNet, `gcsfuse` v3+, DeepSeek 3FS, DAOS, EROFS, and Linux 6.9–6.14+ FUSE:

1. **POSIX is a compatibility skin, not the storage engine.** Modern systems store data in content-addressed, KV, or chunked substrates and deliberately relax expensive POSIX guarantees (e.g., 3FS drops read-only fd tracking; `gcsfuse` drops in-place random patching; DAOS replaces byte-range locks with versioned epochs).
2. **Metadata is the real bottleneck at scale.** Once NVMe, striping, and RDMA solve raw bandwidth, `stat`/`open`/`readdir` storms and object-store `LIST` calls dominate latency and cost.
3. **Split metadata from data, and bypass the generic layer on hot I/O.** (Lustre: RPC + RDMA; 3FS: FUSE + USRBIO; DAOS: `dfuse` + `libioil`; Linux 6.9+: FUSE + `FUSE_PASSTHROUGH`.)
4. **Training storage is crowded; *AI agent execution storage* is wide open.** Training workloads (TB/s sequential reads, giant checkpoints) have Lustre, 3FS, DAOS, `gcsfuse`, WEKA, and VAST. Agent sandboxes have the inverse profile: thousands of ephemeral environments, millions of tiny files, sub-second attach, turn-by-turn CoW snapshots/forks, and search (`grep`) without hydrating the tree.

---

## 2. Unified Two-Layer Architecture Over One Shared CAS

In a production agent sandbox host, **block storage (`ublk`)** and **file virtualization (`merklefs`)** are complementary upper layers sharing one host-wide content-addressed cache underneath:

```mermaid
flowchart TB
    subgraph Sandbox["Agent Sandbox (Container or microVM)"]
        ROOT["/  (OS, toolchains, build cache, DBs)"]
        WS["/workspace  (Repos, artifact trees, agent edits)"]
    end

    subgraph BlockLayer["Block Layer: Multi-Device ublk Cloud Disk"]
        FS["Guest ext4 / XFS"]
        UBLK["ublk Daemon (LBA -> chunk map, FLUSH/FUA, CoW, QoS, USER_RECOVERY)"]
        FS --> UBLK
    end

    subgraph FileLayer["File Layer: merklefs"]
        MFS["merklefs (Canonical Merkle shards, CoW Delta Map, SWAP_SUBTREE, trigram grep)"]
    end

    subgraph SharedCAS["Shared Host Engine: Stampede-Proof NVMe CAS + Prehydrator"]
        CAS["Content-Addressed Blobs & Chunks (BLAKE3) · Singleflight · S3-FIFO Eviction"]
        OBJ["Regional Cache-Aside / Object Storage / Git Server"]
        CAS --> OBJ
    end

    ROOT --> FS
    WS --> MFS
    UBLK -->|"lazy base-image chunks + incremental disk snapshots"| CAS
    MFS -->|"lazy metadata shards + file blobs + per-turn snapshots"| CAS
```

### Why split `/` vs. `/workspace`

| Dimension | `ublk` Cloud Block Disk (`/`) | `merklefs` (`/workspace`) |
|---|---|---|
| **Sees** | Raw blocks (`LBA`, `len`), `FLUSH`, `FUA`, `DISCARD` | Paths, directories, Git commits, file boundaries |
| **POSIX & heavy local writes** | **100% native** (`ext4`/`XFS` handles `flock`, `mmap`, SQLite, `target/`, `node_modules/`) | CoW delta map + VFS semantics |
| **Dynamic repo / artifact attach** | Poor (requires pre-baked disk image or copy) | **Instant** (`SWAP_SUBTREE` attaches any commit or nested tree in ms) |
| **Agent-aware features** | Blind to filenames/commits | **Native** (exact per-turn file diff from Delta Map + content-addressed per-subtree trigram `grep`) |
| **VM boundary** | Clean (`virtio-blk` directly into Firecracker/Kata microVM) | Needs `virtiofs` / FUSE bridge across VM boundary |

---

## 3. Component Deep Dives

### 3.1 Shared Host Engine: Stampede-Proof NVMe CAS + Prehydration Daemon
A reusable Rust crate/service shared by both `merklefs` and `ublk`:

- **Streaming Singleflight (Thundering-Herd Protection):** Coalesces 200 simultaneous misses for the same `content_id` into one backend fetch. Must decouple fetch lifetime from caller #1 (don't cancel while other waiters remain; only cancel when refcount drops to 0).
- **Atomic Commit & Integrity:** Stream into `tmp/<uuid>`, compute BLAKE3/SHA-256 on the fly, atomic `rename()` into `cas/<prefix>/<hash>`, and optionally seal immutable via `fs-verity`.
- **Safe Eviction Under Live `FUSE_PASSTHROUGH` Handles:**
  - *Trap:* `unlink()` on an NVMe CAS file while a `FUSE_PASSTHROUGH` `backing_id` is open does **not** free disk blocks until `FUSE_DEV_IOC_BACKING_CLOSE`—causing false free-space accounting and `ENOSPC`.
  - *Solution:* Maintain explicit pin counts + a bounded LRU pool of `backing_id` leases; evict only unpinned entries using scan-resistant **S3-FIFO** (preventing a large scan/build from wiping hot shared blobs).
- **Priority-Scheduled Background Prehydration:** Record `(profile_id, ordered content_id access trace)` on run 1; on run 2+, prefetch into CAS + warm RAM (`POSIX_FADV_WILLNEED`) strictly rate-limited below foreground demand misses so tail latency stays flat.

### 3.2 Multi-Device `ublk` Cloud Block Disk
A single Rust daemon (`libublk`) serving many `/dev/ublkbN` devices over `io_uring`:

- **Instant Lazy Snapshot Hydration (<50 ms attach):** Virtual disk divided into fixed chunks (e.g., 256 KiB–1 MiB) tracked by an LBA mapping table (`Unallocated | BaseSnapshot(hash) | LocalDirty(nvme_off) | Trimmed`). Cold reads pull from the shared CAS; boot-LBA traces prefetch hot boot blocks.
- **Crash Consistency (`FLUSH`, `FUA`, `DISCARD`):** Persist dirty writes to a local NVMe log/WAL before acknowledging `UBLK_IO_OP_FLUSH` so guest `ext4`/`XFS` journaling survives crashes (verifiable via kill `-9` + `fsck`).
- **Incremental Snapshots & O(1) Clones:** Freeze the dirty LBA map at a `FLUSH` barrier, upload only dirty chunks + a small snapshot manifest to object storage, and clone N instant CoW disks from the snapshot ID.
- **Per-Device QoS:** Token-bucket IOPS and MiB/s limiters per `ublk` queue to contain noisy neighbors and protect p99 tail latency.
- **Live Daemon Restart (`UBLK_F_USER_RECOVERY`):** Restart/upgrade the daemon while `/dev/ublkbN` stays mounted and active I/O pauses/resumes with zero guest I/O errors.

---

## 4. Prior Art & Open Gaps in `ublk` Block Storage

| Existing Project | What It Does | Remaining Gap |
|---|---|---|
| **`containerd/overlaybd`** *(CNCF, C++)* | Lazy-loads OCI layers as `/dev/ublkbN` over HTTP with local NVMe cache, writable CoW upper layer, and registry commits. | In `ublk` mode: **1 daemon per device** (killing it removes the device—no `UBLK_F_USER_RECOVERY`), and **isolated cache per device** (no shared host-wide CAS across sandboxes). |
| **`ublksrv` / `libublk-rs` / `rublk`** | Low-level C++/Rust `ublk` frameworks and simple targets (`loop`, `qcow2`, `null`). | No cloud/object-store snapshots, shared CAS, or QoS. |
| **Ceph `rbd-ublk` & SPDK `ublk`** | High-speed `ublk` frontends replacing NBD/TCMU/iSCSI for enterprise SANs. | Cluster storage frontends, not ephemeral object-store-backed sandbox disks. |
| **Cloud / Sandbox Platforms** *(EBS, PD, Modal, E2B, Fly)* | Custom hypervisor offload (`vhost-user-blk`, Nitro, Titanium), `dm-thin`, ZFS, or proprietary lazy drivers. | Closed-source; early open-source Rust `ublk`+S3 repos are nascent. |

**Unoccupied niche:** One multi-device Rust daemon combining **shared host-wide CAS + singleflight**, **object-store lazy snapshots + incremental CoW**, **per-device QoS**, and **`UBLK_F_USER_RECOVERY`**—backed by the same CAS crate as `merklefs`.

---

## 5. Container & MicroVM Runtime Integration

Container execution splits into two layers:
- **High-level runtime (`containerd` / `CRI-O`):** Pulls OCI images, delegates rootfs preparation to a **snapshotter plugin** (default `overlayfs`, or custom plugins like `overlaybd`, `nydus`, or a `merklefs`/`ublk` snapshotter), sets up networking, and invokes a low-level OCI runtime.
- **Low-level OCI runtime:** Enforces the actual isolation boundary for untrusted AI-generated code.

### Isolation Options & Storage Wiring

| Runtime | Isolation Mechanism | Boot / Overhead | How `ublk` & `merklefs` Plug In | Typical Users |
|---|---|---|---|---|
| **`runc` / `crun`** *(standard containers)* | Linux **namespaces** + **cgroups** + **seccomp** (shared host kernel) | ~10–50 ms; near-zero overhead | Direct bind-mounts on host for `/` (mounted `ublk`) and `/workspace` (`merklefs`). | Docker/K8s, trusted CI. **Insufficient alone** for untrusted multi-tenant agent code (shared kernel = escape risk). |
| **`gVisor` (`runsc`)** | **Userspace application kernel (Sentry, Go)** intercepts every syscall; guest never touches host kernel directly | ~50–150 ms; extra syscall/I/O overhead | Host mounts storage → gVisor's **Gofer** proxies file I/O into the sandbox over **LISAFS**. | Google Cloud Run, GKE Sandbox, Modal (strong isolation without requiring nested KVM). |
| **MicroVMs (`Firecracker`, `Cloud Hypervisor`, `Kata`)** | **Hardware KVM** — dedicated tiny Linux guest kernel (~5 MB RAM overhead) + minimal Rust VMM | ~50–125 ms cold; **<10 ms** from VM snapshot | **Cleanest fit:** `/` = `ublk` exposed via **`virtio-blk`**; `/workspace` = host `merklefs` via **`virtiofs`** (Cloud Hypervisor / Kata) or **in-guest client over `virtio-vsock`** (Firecracker, which intentionally omits `virtiofs`). | AWS Lambda/AgentCore, E2B, Fly.io, Baseten/Blaxel, frontier code sandboxes. |
| **V8 / Wasm Isolates** | Language-level memory sandbox (no Linux OS) | <5 ms | Userspace / WASI virtual FS | Cloudflare Workers (cannot run arbitrary bash/`gcc`/`cargo`). |

### Host-vs-Guest Split Under Hardware-Isolated VMs
Once each sandbox runs inside a KVM microVM, the guest cannot open host NVMe fds directly (`FUSE_PASSTHROUGH` does not cross a VM boundary). Putting the **trust boundary at the content-addressed API** gives the cleanest security and portability across Firecracker, Cloud Hypervisor, and AKS Kata:

- **Host side (trusted, shared across all VMs):**
  - **Shared NVMe CAS + Shard Cache + Singleflight daemon**, exposing *only* immutable content-addressed RPCs over **`virtio-vsock`** (or TCP): `GET_SHARD(hash)`, `GET_BLOB(hash)`, `PUT_BLOB`. The host never parses a guest path or symlink (eliminating `virtiofs` path-traversal / symlink-escape surface).
  - **Block layer (`ublk` / `virtio-blk`)** serving each VM's `/` root disk and fast local scratch disk.
- **Guest side (untrusted, inside each VM):**
  - **`merklefs` FUSE client** (`io_uring` + in-guest `FUSE_PASSTHROUGH` onto the guest's scratch volume) owning POSIX, the **CoW Delta Map**, and per-turn snapshots. Because a guest kernel bug only crashes *that one VM*, running privileged in-guest `FUSE_PASSTHROUGH` (or an experimental guest kernel module) carries zero multi-tenant host blast radius.
  - **Clean pause/resume:** All open fds, dentries, and Delta Map state live inside the guest's own RAM snapshot.

### Cross-VM Page-Cache Sharing Trade-off (Host Cache vs. True DAX)
- **What `vsock` CAS and plain `virtio-blk` *still* share:** Network fetches and host NVMe I/O (1 copy on host NVMe + host page cache; VM #2..#N copy from host RAM at multi-GB/s without hitting NVMe or object storage).
- **What you give up without DAX:** **Guest RAM deduplication** (double caching). If 100 VMs each read 1 GiB of shared binaries/repo files, host RAM holds 100 copies (100 GiB) plus copy CPU on cold start and worse physically-indexed L3 cache locality.
- **When true zero-duplicate-RAM sharing (`FSDAX` via `virtio-pmem` + uncompressed EROFS, or `virtiofs` DAX) pays off:** High-density **same-org / single-tenant** fleets (e.g., 200 eval/agent VMs on one monorepo) where RAM is the #1 COGS bottleneck—cutting read-only RAM 2–4× and sharing L3 cache lines across VMs.
- **Why to skip cross-VM DAX on multi-tenant hostile clouds:** Shared physical RAM pages reintroduce cross-tenant CPU cache side channels (Flush+Reload / Spectre) and expensive cross-VM EPT TLB shootdowns on eviction.

### Full Sandbox Checkpoint & Restore (MicroVM + `ublk` + `merklefs`)
1. **Pause / Checkpoint:** Pause vCPUs → save **vCPU/device state** (`vmstate`) + **dirty guest RAM pages** → flush & snapshot **`ublk`** (dirty LBA chunks) → call `SNAPSHOT` on **`merklefs`** (dirty workspace files). Upload only deltas to regional cache / object storage.
2. **Restore / Fork (on any host):** Load `vmstate` + map guest RAM lazily via **`userfaultfd`** (faulting RAM pages only when touched) + attach the `ublk` snapshot (`virtio-blk`) and reconnect guest `merklefs` to the host CAS over `virtio-vsock` → resume vCPUs.
3. **Result:** The sandbox wakes up mid-session with running processes, open shells, memory, disk, and workspace intact in tens of milliseconds—and can be forked O(1) across parallel subagents.

### Prototyping Path
- Start with **`runc` / `crun` / `unshare`** on a Linux 6.14+ VM while building and benchmarking storage (no nested-KVM friction).
- Add **Firecracker** (`virtio-blk` + `virtio-vsock`) or **Cloud Hypervisor** (`virtio-blk` + `virtiofs` / `virtio-pmem`) once the storage layers are solid (enable nested virtualization on the dev VM, or test on bare-metal Linux).

---

## 6. Recommended Build Sequence

1. **Phase 0 ([`benchmark-plan.md`](benchmark-plan.md)):** Run `fuse-fastpath-bench` on Linux 6.14+ (Native vs. Classic `/dev/fuse` vs. Kernel FUSE-over-`io_uring` vs. `FUSE_PASSTHROUGH` vs. Mini-USRBIO, plus optional EROFS-over-`ublk`). Establishes real `fio` + `perf` data first.
2. **Phase 1 (Shared CAS Crate + `merklefs` Userspace Prototype):** Build the stampede-proof NVMe CAS + prehydrator behind a **transport-agnostic RPC trait** (direct local for `runc`/dev; `virtio-vsock`/TCP for Firecracker & AKS Kata), then layer `merklefs` (canonical shards, CoW Delta Map, `SNAPSHOT`, `SWAP_SUBTREE`, content-addressed trigram grep) on top via `FUSE_PASSTHROUGH` + `io_uring`.
3. **Phase 2 (Optional Frontends):** Add either an in-kernel/FUSE-BPF fast path for `merklefs` (if Phase 0 shows `open()` storms dominate) **or** a multi-device `ublk` cloud-disk frontend reusing the Phase 1 CAS crate.
