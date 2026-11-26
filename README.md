# merklefs

A format-agnostic, shard-addressed Merkle virtual filesystem with an in-driver Copy-on-Write delta map, O(changed files) snapshotting, and atomic subtree swaps—built for ephemeral AI agent sandboxes, large monorepos, and multi-hundred-GB artifact trees.

## Architecture Call (v0.1)

- **Narrow-waist ABI:** Canonical sorted binary directory shards (`shard_id`) + content-addressed blobs (`content_id`). Format adapters (Git, artifact manifests, OCI) stay in userspace.
- **VM-friendly trust boundary:** Transport-agnostic CAS RPC trait (`GET_SHARD`, `GET_BLOB`, `PUT_BLOB`)—local direct for containers/dev, `virtio-vsock`/TCP for Firecracker and Kata microVMs (no `virtiofs` host-path attack surface).
- **In-sandbox fast path:** Guest-side FUSE-over-`io_uring` + `FUSE_PASSTHROUGH` onto local scratch, with a CoW Delta Map (`FICLONE` reflinks) for O(changed files) per-turn snapshots and O(1) clones.

## Planned Workspace Layout (v0.1)

- `crates/merklefs-core` — Canonical binary shard encoder/validator/O(log N) lookup, CoW Delta Map, `snapshot()` path-copying, `swap_subtree()`, Criterion benchmarks.
- `crates/merklefs-cas` — BLAKE3 local NVMe CAS, streaming singleflight (stampede protection), pin-safe S3-FIFO eviction, transport-agnostic RPC trait.
- `crates/merklefs-fuse` — Linux FUSE daemon (`io_uring` + `FUSE_PASSTHROUGH` + live snapshot/swap control).
- `bench/` — Reproducible `fio` + `perf` comparison (Native vs. Classic `/dev/fuse` vs. Kernel FUSE-over-`io_uring` vs. `FUSE_PASSTHROUGH` vs. Mini-USRBIO).

## Docs

- [Architecture & Design Doc](docs/design.md)
- [Unified Sandbox Storage Stack (CAS, `merklefs`, `ublk`, Runtimes)](docs/sandbox-storage-stack.md)
- [Phase 0: Linux FUSE Fast Paths Benchmark Plan](docs/benchmark-plan.md)
