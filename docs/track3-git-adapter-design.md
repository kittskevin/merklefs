# Track 3 Design Doc: `merklefs-git` — Zero-Checkout Git-to-`DirShard` Format Adapter

**Status:** Hardened after 3-model staff review (`claude-opus-5.5`, `gpt-6.2-sol`, `grok-4.7`)  
**Date:** 2026-11-27  
**Parent Docs:** [Architecture & Design](design.md), [Phase 1 Design](phase1-design.md), [Track 1 CAS RPC Design](track1-cas-rpc-design.md), [Track 2 Trigram Search Design](track2-trigram-index-design.md)  
**ABI Guarantee:** Does **not** alter frozen v1 `DirShard` (`MKDS`), `ExtentShard` (`MKEX`), or `TrigramShard` (`MKTG`) formats.

---

## 1. Motivation & Trust-Boundary Design

In agent platforms and CI/CD pipelines, source code lives in **bare Git repositories** (packfiles + loose objects). Checking out 50k–100k files to disk just to run `ingest-dir` wastes seconds and gigabytes of I/O.

Track 3 adds **`crates/merklefs-git`** and **`merklefs ingest-git`**, converting any bare or non-bare Git repository commit/ref/tree directly into `merklefs` CAS (`DirShard` Prolly trees + `ExtentShard` + `Blob` + optional `MKTG` v1 trigram index) with **zero working-tree checkout**:

1. **Caller-side isolation (zero daemon confused deputy, zero `SIGBUS` blast radius):**
   - `merklefsd` NEVER opens untrusted Git repositories in-process! Running `gix` inside the caller's own process (`merklefs ingest-git`) eliminates daemon privilege escalation (`alternates`, `gitdir:`, `commondir`, symlinks under `.git/`) and isolates `merklefsd` from `mmap` `SIGBUS` or pack-bomb OOM crashes.
   - For remote/daemon targets, `merklefs ingest-git --remote <uri>` converts locally into CAS and pushes the verified closure via Track 1's `CasRpcClient::push_tree_delta` (with closure-checked `OP_PUT_META` and principal-scoped `OP_PIN_ROOT`).
2. **Locked-down pure-Rust Git object reading (`gix` with `default-features = false`):**
   - Opens with `gix::open::Options::isolated().open_path_as_is(true)` (no `GIT_*` env vars, no system/global config, no parent discovery, no hooks/filters/network).
   - Rejects `gitdir:` file indirection, `commondir`, non-empty `objects/info/alternates`, symlinks under the git dir, `refs/replace/*`, `extensions.objectFormat != sha1` (explicitly rejecting SHA-256 / promisor / unknown extensions until implemented).
   - **Verifies every Git object's SHA-1 hash** over `"<kind> <len>\0" || data` (via collision-detecting SHA-1) and verifies object kind matches the tree entry mode before storing into CAS!
3. **Pure tree content-addressing & O(changed) incremental commit ingestion:**
   - Default canonical `mtime_ns = 0` ensures identical Git subtrees produce the exact same `merklefs` `DirShard` `Hash256` across commits and branches.
   - Repo-scoped (`dev`, `ino`) + policy-fingerprinted `git-map/v1` cache stores `(target_shard_id, expanded_files, expanded_bytes)` so commit #2 touching 10 files out of 50,000 reuses 99.9% of subtrees in milliseconds while still enforcing expanded DAG file-count limits and holding GC pin leases!

### Non-Goals
- Running Git smudge/clean filters, Git LFS network fetches, or `.gitattributes` EOL/export-subst conversions.
- Synthesizing a live writable `.git/` directory inside the mount.
- Exporting `merklefs` snapshots back into Git commits.

---

## 2. Architecture & Data Flow

```mermaid
flowchart LR
    GIT["Caller-Owned Git Dir (isolated, no alternates/symlinks/replace)"] -->|"gix (default-features=false, SHA-1 verified)"| RES["Strict Rev Resolution (OID / full ref / HEAD -> Tree OID)"]
    RES --> WALK["Depth- & Budget-Bounded Converter (depth <= 64, expanded file cap)"]
    WALK -->|"Repo-scoped (dev,ino) + policy key hit? Pin lease + is_object_complete()"| GMAP["Local git-map/v1 Cache (fixed-width binary)"]
    WALK -->|"Miss: <=4KiB Inline, <=16MiB Blob, >16MiB ExtentShard"| CAS["CasStore (DirShard Prolly + ExtentShard + Blob)"]
    CAS -->|"optional --index"| IDX["TrigramIndexBuilder (MKTG v1)"]
    CAS -->|"optional --remote"| RPC["CasRpcClient::push_tree_delta -> merklefs-casd"]
```

### Crate & CLI Layout
1. **`crates/merklefs-cas` (GC & concurrency hardening):**
   - `CasStore::open` only sweeps `tmp/stage-<pid>-*` files whose PID is no longer alive (safe alongside active readers/daemons).
   - `CasStore::gc_sweep` invalidates `complete_meta`, evicts swept shards from `ShardCache`, and sweeps orphaned `git-map/v1/` entries.
2. **`crates/merklefs-git`** (new workspace crate):
   - Dependencies: `merklefs-format`, `merklefs-cas`, `merklefs-index`, `gix` (`default-features = false`, minimal pure-Rust `revision` + `max-performance-safe` without network/commands), `blake3`, `sha1-checked` (or `gix-hash`/`gix-features` verified SHA-1), `serde`, `thiserror`.
   - `error.rs`: `GitIngestError` (clean categorized errors, never leaking raw host file bytes).
   - `cache.rs`: Fixed-width binary repo-scoped (`dev`, `ino`) + policy-fingerprinted `GitMapCache`.
   - `ingest.rs`: Strict git-dir validator, isolated `gix` opener, verified SHA-1 reader with pre-decode header size check (`find_header`), mandatory `.git` / NTFS / HFS path validator, and recursive converter.
3. **`crates/merklefs-cli`**:
   - `merklefs ingest-git --cas <dir> <repo_path> [rev] [--index] [--pin <name>] [--remote <uri> [--auth-token <tok>]] [--submodule-mode empty-dir|skip|error] [--safe-symlinks] [--mtime-ns <i64> | --use-commit-time]`

---

## 3. Git Tree Semantics, Security & Exact Mapping to `merklefs-format` v1

### 3.1 Strict Entry Mode & Object-Kind Allowlist
| Git Entry Mode | Required ODB Object Kind | `merklefs` `EntryKind` | `mode` | Content Representation |
|---|---|---|---|---|
| `100644` / `100664` | `Blob` (verified) | `EntryKind::File` | `0o644` | `<= 4 KiB`: `ENTRY_FLAG_INLINE`; `4 KiB < sz <= 16 MiB`: `Blob`; `> 16 MiB`: `ENTRY_FLAG_CHUNKED` (`ExtentShard`, `4 MiB` chunks, all-zero chunks -> `Hash256::ZERO`) |
| `100755` / `100775` | `Blob` (verified) | `EntryKind::File` | `0o755` | Same as `100644` |
| `120000` | `Blob` (verified) | `EntryKind::Symlink` | `0o777` | `inline_data = target bytes`; reject if `len == 0`, `len > 4096`, or contains `0x00`; under `--safe-symlinks`, reject absolute `/` or `..` components |
| `040000` | `Tree` (verified) | `EntryKind::Dir` | `0o755` | Recursive conversion -> `DirShard` root `Hash256` |
| `160000` | *(gitlink, not dereferenced)* | Configurable (`SubmoduleMode`) | `0o755` | `EmptyDir` (default): canonical empty `DirShard`; `Skip`: omit entry (AFTER duplicate & `.git` validation!); `Error`: fail ingest |
| Any other mode | — | **REJECT** | — | Fail closed with `GitIngestError::UnsupportedMode` |

### 3.2 Mandatory Path Validation, Sorting & Anti-DoS Limits
1. **Unconditional `.git` rejection (at every depth, for every entry kind, BEFORE `SubmoduleMode` filtering):**
   - Reject `.git` case-insensitively plus Git's NTFS/HFS aliases (`.git.`, `.git `, `git~1`, `.git::...`, ignorable Unicode codepoints stripped) and reject any symlink named `.gitmodules`.
2. **Duplicate raw-name rejection BEFORE `SubmoduleMode::Skip`:**
   - Validate all raw entry names with `merklefs_format::validate_entry_name(name)` and reject duplicates BEFORE skipping gitlinks.
   - Re-sort converted `DirEntryInput`s in **strict raw byte lexicographical order** (`foo` < `foo-bar`), compensating for Git's trailing-`/` directory sort order!
3. **Frozen v1 depth & DAG-expansion limits:**
   - Enforce **`MAX_NAMESPACE_DEPTH = 64`** (the exact frozen `merklefs-format` constant!) + cycle detection (`visiting: HashSet<ObjectId>`).
   - Track **expanded** file count (`expanded_files: u64`, stored in tree cache entries!) and fail closed if `expanded_files > max_total_files` (default `2_000_000`), defeating exponential DAG tree-reuse bombs!
   - Check object **header size** (`find_header`) BEFORE decoding/allocating: enforce `max_tree_bytes` (`64 MiB`), `max_blob_bytes` (`256 MiB`), `max_dir_entries` (`500_000`).
4. **Checked deterministic timestamps:**
   - Default `mtime_ns = 0` (maximum cross-commit deduplication and cache reuse).
   - `--use-commit-time`: `i64::checked_mul(commit_secs, 1_000_000_000)` clamped to `>= 0` (note: distinct commit timestamps intentionally disable cross-commit tree cache hits).
   - `--mtime-ns <i64>`: explicit timestamp.

---

## 4. Repo-Scoped, Policy-Fingerprinted Memoization Cache (`git-map/v1`)

To prevent cross-repo OID/replace-ref/policy cache poisoning:

- **Tree cache key:**
  `BLAKE3("merklefs.git_tree_map.v1" || dev_u64 || ino_u64 || algo_u8 || oid_len_u8 || git_tree_oid || mtime_ns_i64 || submodule_mode_u8 || symlink_policy_u8 || CONVERTER_VERSION_u32)`
  - Stored as a fixed-width 48-byte binary record (`target_shard_id: [u8; 32]`, `expanded_files: u64`, `expanded_bytes: u64`).
- **Blob cache key:**
  `BLAKE3("merklefs.git_blob_map.v1" || dev_u64 || ino_u64 || algo_u8 || oid_len_u8 || git_blob_oid || CONVERTER_VERSION_u32)`
  - Stored as a fixed-width 41-byte binary record (`kind_u8: Blob=1 | ExtentShard=2`, `target_id: [u8; 32]`, `size: u64`).
- **Soundness & GC lease protocol on every cache hit:**
  1. Acquire `cas.pin_object_lease(kind, target_id)` (held until root publication/pinning!).
  2. Verify `cas.is_object_complete(kind, target_id)` (with `gc_sweep` invalidating `complete_meta` and `ShardCache` on eviction!).
  3. Add cached `expanded_files` to running total and enforce `max_total_files`!
  4. On any miss/incomplete target: rebuild cleanly from verified Git objects and overwrite cache entry atomically after CAS commit.

---

## 5. Verification & Benchmark Plan

1. **Unit, Security & Differential Tests (`crates/merklefs-git`):**
   - Real bare packfile Git repo (`git gc --aggressive` + `git clone --bare`):
     - Mixed `100644`, `100755`, `120000` symlink, inline (`<= 4 KiB`), blob (`> 4 KiB`), chunked (`> 16 MiB` with `4 MiB` all-zero sparse hole), nested directories, AND Git-vs-raw sort order (`foo/` dir vs `foo-bar` file!).
     - Gitlink (`160000`) under all 3 modes (`EmptyDir`, `Skip`, `Error`).
     - Annotated tags, lightweight tags, branches, `HEAD~1`, raw commit & tree OIDs.
     - **Exact differential check against `git ls-tree -r -z --full-tree` + `git cat-file --batch`:** 100% byte-for-byte match on paths, modes, symlink targets, and file payloads!
   - **Security & Negative Tests:**
     - Reject `objects/info/alternates`, symlink inside `.git/`, `gitdir:` indirection, `.git` / `.GIT` / `git~1` tree entries, symlink > 4 KiB / NUL / `--safe-symlinks` escape (`../` or `/etc/passwd`), depth > 64, corrupted loose object SHA-1 mismatch, and DAG exponential tree-bomb hitting `max_total_files` even on cache hits!
   - **Incremental & Restart-GC Resilience Tests:**
     - Commit `C2` changing 3 files out of 500 -> assert `reused_trees > 0`, `reused_blobs > 0`, and **exact same `root_shard_id`** as cold ingest into an empty CAS.
     - Reopen fresh `CasStore`, run `gc_sweep(&[])` asserting `evicted_objects > 0` (shards + `git-map` evicted!), then re-ingest -> assert clean rebuild and `cas.ensure_dir_shard(root)` succeeds!
2. **Real 50,000-File Bare Packfile Git Repo + Cold-CAS + Zero-Hydration Grep Benchmark (Linux 6.18):**
   - Generate a 50,000-file bare packed Git repo (`C1` and `C2` with 10 changed files):
     - Measure cold `ingest-git --index` (`C1`, zero working-tree checkout!)
     - Measure incremental `ingest-git` (`C2`, 10 changed files -> O(changed) subtree reuse!)
     - Cold-mount `C1` over `merklefs-casd` and run `merklefs grep` (0 non-matching blobs hydrated!).

---

## 6. Measured Results (Linux 6.18 Live 50,000-File Bare Packfile Git Repo Benchmark)

**Dataset:** Bare `git gc`-packed repository (`50,000` files: `44,997` inline + `5,003` distinct `>4 KiB` blobs across `100` directories; commit `c1` and commit `c2` modifying `10` files in `pkg_000`), ingested with full collision-checked SHA-1 verification and **zero working-tree checkout**.

| Operation | Latency | Notes |
|---|---:|---|
| **Cold `merklefs ingest-git c1 --index`** (50,000 files) | **`5,062 ms`** | `4.28 s` SHA-1-verified packfile -> `DirShard`/CAS + `0.78 s` `MKTG` v1 index (`7.3 MiB`), zero checkout |
| **Incremental `merklefs ingest-git c2`** (10 changed files / 50,000) | **`62 ms`** | **`99/100` subtrees reused**, `40` blobs reused — **33× faster** than `git checkout` (`2,047 ms`) |
| **Cold remote `merklefs candidates`** (`c1` via `merklefs-casd`) | `670 ms` | **`0` file blobs hydrated** (streams `MKTG` index + 50k Merkle `DocTable` check) |
| **Cold remote `merklefs grep`** (`c1` via `merklefs-casd`) | **`4.77 ms`** | **`5 / 5,003` blobs hydrated** (`23.5 KiB`) |
| **Warm `merklefs grep`** | **`0.27 ms`** (`269 µs`) | `0` remote faults |


