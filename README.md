# merklefs

A format-agnostic, shard-addressed Merkle virtual filesystem with an in-driver Copy-on-Write delta map, O(changed files) snapshotting, and atomic subtree swaps—targeting ephemeral AI agent sandboxes, large monorepos, and multi-hundred-GB artifact trees.

## Docs

- [Architecture & Design Doc](docs/design.md)
- [Phase 0: Linux FUSE Fast Paths Benchmark Plan](docs/benchmark-plan.md)
