# Track 2 Design Doc: Content-Addressed Trigram Search (`merklefs grep` & `merklefs candidates`)

**Status:** Hardened after 3-model staff review (`claude-opus-5.5`, `gpt-6.2-sol`, `grok-4.7`)  
**Date:** 2026-11-26  
**Parent Docs:** [Architecture & Design](design.md), [Unified Sandbox Storage Stack](sandbox-storage-stack.md), [Phase 1 Design](phase1-design.md), [Track 1 CAS RPC Design](track1-cas-rpc-design.md)  
**ABI Guarantee:** Does **not** alter frozen v1 `DirShard` (`MKDS`) or `ExtentShard` (`MKEX`) binary layouts or Merkle root hashes.

---

## 1. Motivation & Goals

AI coding agents spend a huge share of every turn running `grep`/`rg` across large repositories. On a lazy virtual filesystem, stock POSIX `rg` opens and reads **every file in the tree**, forcing hydration of 100,000+ untouched blobs from remote storage.

Track 2 makes trigram search **native to `merklefs`** without breaking the frozen v1 `DirShard` format:
1. **Content-addressed `TrigramShard` index (`crates/merklefs-index`):** Built once per immutable `shard_id` (and shared across all mounts/clones/hosts in CAS) so `CLONE` and `SWAP_SUBTREE` get instant index availability without hydrating file blobs.
2. **Lock-free, inode-accurate Delta-Map consistency (`OverlayTree`):** Queries evaluate immutable Merkle `TrigramShard`s, apply a root-reachable `OverlayTree` captured under a single brief read lock (covering in-place `dirty_inodes` edits, chunked `write_chunked` edits, creations, unlinks, opaque `mkdir`s, clean file renames, directory renames/`SubtreeBind`, `SWAP_SUBTREE`, and exact `active` > `frozen` > `base` precedence), and scan live dirty/relocated files—guaranteeing **exact, real-time results** while hydrating **only matching candidate blobs**.
3. **Post-`SNAPSHOT` Merkle-diff index reuse:** After `SNAPSHOT` + `ADVANCE_BASE` advances `base_root` from `R_0` to `R_1`, `MountInstance` retains `last_indexed_root = Some(R_0)` and runs a metadata-only Merkle diff `diff_dir_trees(R_0, R_1)` (pruning equal `DirShard` hashes -> **0 unchanged blobs hydrated**!), overlaying only the changed files on top of `R_0`'s index.
4. **Two clean agent/CLI surfaces:**
   - **`merklefs grep [flags] <mount_id> <pattern>`:** Verifies regex/literal matches directly inside `merklefsd`, returning line numbers, matched lines, and hydration stats (`blobs_hydrated`, `bytes_hydrated`, `used_merkle_diff`).
   - **`merklefs candidates [flags] <mount_id> <pattern>`:** Returns a **sound superset** of candidate relative paths (newline or NUL-delimited `-0`, **zero base blob hydration!**) so an agent harness or thin `rg` wrapper can feed just those candidate paths to stock `ripgrep`. *(Note: an external `rg` reading paths returned by `candidates` is naturally subject to filesystem TOCTOU against concurrent edits after `candidates` returns; `merklefs grep` verifies against the captured mount revision.)*

### Non-Goals
- Intercepting stock POSIX `read()`/`getdents64()` to magically accelerate unmodified `/usr/bin/grep`.
- Full-text linguistic tokenization, BM25 ranking, or AST semantic search (Track 2 targets exact substring & regex code search like `rg` / Zoekt).
- Modifying `merklefs-format` v1 `DirShard` or `ExtentShard` binary layouts (zero ABI break!).

---

## 2. Architecture & Trusted Sidecar Storage

```mermaid
flowchart TB
    Q["merklefs grep / candidates (mount_id, pattern)"] --> PLAN["QueryPlanner (regex-syntax translated HIR -> QueryPlan)"]
    Q --> SNAP["MountInstance::search_overlay() (1 brief read lock -> lock-free OverlayTree)"]
    PLAN --> IDX["Validated TrigramIndex (local CAS or streamed OP_GET_INDEX + DocTable vs DirShard check)"]
    SNAP --> MERGE["Overlay-Aware Candidate Engine (base or R_idx+MerkleDiff + SubtreeRoot + LiveFile)"]
    IDX --> MERGE
    MERGE -->|"candidates RPC (0 blobs hydrated)"| OUT_C["Return Candidate Paths (JSON / newline / -0 NUL)"]
    MERGE -->|"grep RPC (bounded hydrate budget)"| VERIFY["Unified Inline/Blob/Extent/Live Reader + whole-buffer multiline regex verify"]
```

### Sidecar Index Storage & Security Model (Anti-Poisoning)
Because an index is keyed by `target_shard_id` (not its own hash), CRC32C alone cannot prevent a malicious guest from publishing a forged/incomplete sidecar index that silently drops files from grep results. We enforce **four layers of defense**:

1. **Content-addressed index blobs + atomic pointer:**
   - Index bytes are content-addressed with domain-separated BLAKE3 (`"merklefs.trigram_index.v1"`) and stored under `<cas_root>/indexes/blobs/<h[0..2]>/<h[2..4]>/<index_hash>` via atomic staging + full digest verification + `chmod 0444` + `RENAME_NOREPLACE`.
   - A small 64-hex-byte pointer file `<cas_root>/indexes/by-root/v1/<r[0..2]>/<r[2..4]>/<target_shard_id>` atomically maps `target_shard_id -> index_blob_id`.
2. **Read-only CAS RPC (`OP_GET_INDEX = 9`, capability-gated):**
   - `merklefs-cas-rpc` advertises `SERVER_CAP_TRIGRAM_INDEX = 1 << 1` in `HELLO` (older servers omit the bit; clients never trigger protocol errors or disconnects).
   - `OP_GET_INDEX` streams the index bytes using the **existing chunked `BLOB_CHUNK` streaming protocol** (`<= 4 MiB` per frame, up to `MAX_INDEX_BYTES = 256 MiB`—never raising `MAX_FRAME_PAYLOAD`!).
   - **Zero guest `PUT_INDEX` opcode:** Untrusted sandbox guests can never write or poison sidecar index mappings on `merklefs-casd`. Trusted host/CI tooling builds indexes locally or directly against `casd`'s CAS (`merklefs index --cas <dir> <root_id>`).
3. **Mandatory `DocTable` completeness check against Merkle `DirShard` tree:**
   - Before any index loaded from disk/remote is accepted into the verified cache for `target_shard_id`, `verify_doc_table_against_tree(cas, target_shard_id, index)` walks the Merkle `DirShard` + `ProllyCursor` tree (metadata-only, **0 file blobs hydrated!**) and requires **exact 1:1 equality** of sorted `(rel_path, target_id, size, inline/chunked flags)` with `index.docs`.
   - Any missing file, phantom file, non-canonical path, or metadata mismatch causes immediate rejection (never used for exclusion!).
4. **Never trust `DocRecord.target_id` to read file bytes:**
   - Verification ALWAYS reads bytes through the live `MountInstance` (for overlaid/live files) or the verified Merkle `DirEntry` resolved from the tree (`Inline` / `Blob` / `ExtentShard`).
5. **GC integration:** `CasStore::gc_sweep` sweeps orphaned `indexes/by-root/v1/*` pointers whose `target_shard_id` is no longer a live `DirShard`, and sweeps unreferenced `indexes/blobs/*`.

---

## 3. Canonical Binary `TrigramShard` Wire Format (`MKTG` v1)

Explicit little-endian, strictly decoded via `from_le_bytes` (zero unsafe pointer casts or unaligned struct references):

```text
Offset               Size             Section
-------------------  ---------------  ----------------------------------------------------------
0                    80 B             TrigramHeader (magic="MKTG", version=1, flags, target_shard_id,
                                        counts, contiguous section offsets, policy threshold, crc32c)
80                   4 * D B          DocOffsets ([u32; doc_count], relative to doc_records_off)
doc_records_off      ...              DocRecords (D contiguous records sorted strictly by rel_path)
                     0..3 B           Zero padding aligning trigrams_off % 4 == 0
trigrams_off         12 * T B         TrigramTable (T sorted entries: trigram[3], 0u8, post_off, post_len)
postings_off         postings_len B   PostingsPool (contiguous, non-overlapping canonical LEB128 lists)
```

### 3.1 `TrigramHeader` (80 bytes, little-endian)
| Offset | Type | Field | Description |
|---:|---|---|---|
| `0` | `[u8; 4]` | `magic` | `b"MKTG"` |
| `4` | `u16` | `version` | `1` (reject any other version) |
| `6` | `u16` | `flags` | Must equal `TG_FLAG_ASCII_LOWER` (`0x0001`); reject unknown/unset bits |
| `8` | `[u8; 32]` | `target_shard_id` | Exact immutable `DirShard` root this index covers |
| `40` | `u32` | `doc_count` | Total regular files in subtree (`<= MAX_INDEX_DOCS = 4_000_000`) |
| `44` | `u32` | `trigram_count` | Unique sorted trigrams (`T <= 16_777_216`) |
| `48` | `u32` | `doc_offsets_off` | Must equal `80` |
| `52` | `u32` | `doc_records_off` | Must equal `80 + doc_count * 4` |
| `56` | `u32` | `trigrams_off` | 4-byte aligned end of `DocRecords` (`trigrams_off % 4 == 0`) |
| `60` | `u32` | `postings_off` | Must equal `trigrams_off + trigram_count * 12` |
| `64` | `u32` | `postings_len` | Must satisfy `postings_off + postings_len == total_len` |
| `68` | `u32` | `max_indexed_file_bytes` | Exact file size threshold used during indexing (default `4 MiB`) |
| `72` | `u32` | `reserved` | Must be `0` |
| `76` | `u32` | `crc32c` | Castagnoli CRC32C over entire buffer with `[76..80]` zeroed |

### 3.2 `DocRecords` & Unified File Classification
Each `DocRecord` (`43 + path_len` bytes, strictly contiguous, sorted ascending by `rel_path` byte order for deterministic builds):
- `target_id: [u8; 32]` (Merkle `DirEntry.target_id` — blob ID, extent ID, or inline hash, used ONLY for `DocTable` verification against `DirShard`)
- `file_size: u64`
- `doc_flags: u8`:
  - `DOC_FLAG_BINARY = 1 << 0` (`0x01`): NUL byte (`0x00`) found in first `8 KiB` (sniffed EVEN for files `> max_indexed_file_bytes` and chunked `ExtentShard`s—for chunked files, sniff first `8 KiB` of chunk 0, or mark binary immediately if chunk 0 is a `Hash256::ZERO` sparse hole!).
  - `DOC_FLAG_TOO_LARGE = 1 << 1` (`0x02`): Non-binary file with `file_size > max_indexed_file_bytes`. **Mutually exclusive with `DOC_FLAG_BINARY`!**
  - `DOC_FLAG_INLINE = 1 << 2` (`0x04`): Mirrors `ENTRY_FLAG_INLINE`.
  - `DOC_FLAG_CHUNKED = 1 << 3` (`0x08`): Mirrors `ENTRY_FLAG_CHUNKED` (mutually exclusive with `DOC_FLAG_INLINE`).
  - Bits `4..7` must be `0`.
- `path_len: u16` (`1..=4096`)
- `rel_path: [u8; path_len]` (canonical relative path: no leading/trailing `/`, no `//`, no `.` or `..` segments, no `\0`).

### 3.3 Strict Validator Rules (`ValidatedTrigramIndex::parse`)
- `80 <= total_len <= MAX_INDEX_BYTES` (`256 MiB`).
- Exact contiguous ordered layout with zero gaps, zero overlaps, zero trailing garbage, and zeroed alignment padding (`0..3` bytes).
- Every `DocRecord` validated for offsets, flags, canonical path, and strict ascending path sort.
- `TrigramTable` strictly sorted ascending by `[u8; 3]`, `reserved == 0`, `post_len >= 1`, and **strictly contiguous non-overlapping** `post_off` slices covering `0..postings_len` (zero aliased-slice amplification DoS!).
- Posting decoder validates canonical unsigned LEB128 (`<= 5` bytes, 5th byte `<= 0x0F`, no overlong encoding, exact consumption of `post_len`, first delta `>= 0`, subsequent deltas `>= 1`, `checked_add`, final `doc_id < doc_count`).

---

## 4. Indexing, Sound Query Planner & Multiline Verifier

### 4.1 Index-Time Recursive Prolly Walk & Trigram Extraction
- Recursively walks `target_shard_id` via `ProllyCursor` + `EntryKind::Dir` (bounded by `MAX_NAMESPACE_DEPTH = 256`; ignores symlinks; does **not** dedupe identical blobs across paths).
- Uses a unified logical reader supporting all 3 `merklefs-format` regular file representations:
  1. `ENTRY_FLAG_INLINE` (`<= 4 KiB` inline bytes inside `DirShard`)
  2. Single `Blob` (`<= 16 MiB` in `CasStore::ensure_blob`)
  3. Chunked `ExtentShard` (`> 16 MiB` in `CasStore::ensure_extent_shard`, streaming 4 MiB chunks + `Hash256::ZERO` sparse zero holes)
- Always sniffs the first `8 KiB` for `0x00` before applying the `MAX_INDEXED_FILE_BYTES` (`4 MiB`) cap, so large binaries (`.so`, `.png`, weights) are marked `DOC_FLAG_BINARY` and **never hydrated on text grep**.
- For non-binary files `<= MAX_INDEXED_FILE_BYTES`, extracts all unique ASCII-lowercased 3-byte sliding windows `b.to_ascii_lowercase()`.

### 4.2 Sound `QueryPlan` Compiler (`regex-syntax`) & Verifier Parity

Planner (`regex_syntax::ParserBuilder`) and Verifier (`regex::bytes::RegexBuilder`) ALWAYS use the **exact same options**:
- `case_insensitive(opts.ignore_case)`
- `multi_line(true)`, `crlf(true)`, `dot_matches_new_line(false)`, `unicode(true)`
- `nest_limit(64)`, `size_limit(10 << 20)`, `dfa_size_limit(10 << 20)`
- Fixed-string mode (`-F`) escapes the pattern via `regex_syntax::escape(pattern)` and feeds it through the **exact same** HIR planner + verifier so `-F` and `-F -i` never diverge from regex semantics!

```rust
pub enum QueryPlan {
    None,                    // unsatisfiable (matches nothing)
    FullScan,                // matches all docs allowed by binary policy (including <3-byte files!)
    Trigram([u8; 3]),        // ASCII-lowercased 3-byte window
    All(Vec<QueryPlan>),     // intersection: All(FullScan, X) = X; All(None, X) = None
    Any(Vec<QueryPlan>),     // union:        Any(FullScan, X) = FullScan; Any(None, X) = X
}
```

- **Sound ASCII & Unicode case folding:**
  - `HirKind::Literal(bytes)`: ALWAYS ASCII-lowercase every byte before extracting 3-byte windows (fixes mixed-case literals like `getUserId`!).
  - `HirKind::Class(cls)`: If EVERY codepoint/byte in the class is pure ASCII (`<= 0x7F`) AND all fold to the **single same** `b.to_ascii_lowercase()` (e.g. `{'A', 'a'}` -> `b'a'`), emit that single byte as a literal unit! Under Unicode `-i`, `k` (`{'K','k','K'}`), `s` (`{'S','s','ſ'}`), and `é` (`{'É','é'}`) include non-ASCII codepoints, so they automatically return `None` and **break the trigram run**—guaranteeing **zero false negatives** on Unicode folds!
- **Strict concatenation boundary:** Inside `HirKind::Concat(subs)`, ONLY concatenate contiguous literal / single-ASCII-fold byte units (optionally skipping zero-width `Look`/`Empty`). **NEVER** glue literals across `Repetition` (`ab+c` must NOT emit `abc`!), `Class` (`foo.bar` must NOT emit `oob`!), or `Alternation`!
- **Bounded plans without false negatives:**
  - `All` exceeding `MAX_QUERY_TRIGRAMS` (`64`) may soundly keep 64 trigrams (fewer intersected constraints = superset).
  - `Any` exceeding `MAX_UNION_BRANCHES` (`64`) or containing ANY `FullScan` branch **MUST** degrade to `FullScan` (NEVER truncate an `Any`!).
- **Binary & `TOO_LARGE` execution policy:**
  - Default (`--binary=false`): `FullScan` = all docs with `DOC_FLAG_BINARY == 0` (including `<3`-byte files); always union in `DOC_FLAG_TOO_LARGE` docs.
  - `--binary=true`: `FullScan` = all `0..doc_count`; always union in `(DOC_FLAG_BINARY | DOC_FLAG_TOO_LARGE)` docs.
- **Whole-buffer multiline verification:** Run `re.find_iter(buf)` on the file buffer (`multi_line(true)`, `crlf(true)`) and map match byte offsets to 1-based line numbers + line slices (stripping trailing `\n` / `\r\n`). Correctly handles `^`, `$` with CRLF, AND cross-line patterns like `foo\nbar`!

---

## 5. Lock-Free Inode-Accurate Delta-Map Integration (`OverlayTree`)

### 5.1 Single-Lock `SearchOverlaySnapshot` (Zero Deadlocks, Zero I/O Under Lock)

Because `parking_lot::RwLock` is non-reentrant, `MountInstance::search_overlay(&self)` acquires `inner.read()` **once**, builds a compact root-reachable `OverlayTree` in memory covering only directories touched by deltas/dirty descendants (zero CAS I/O), and **releases the lock before any index lookup or file read**:

```rust
pub struct SearchOverlaySnapshot {
    pub base_root: Hash256,
    pub last_indexed_root: Option<Hash256>,
    pub base_epoch: u64,
    pub dirty_gen: u64,
    pub root_overlay: OverlayDir,
}

pub struct OverlayDir {
    pub opaque_base: bool,
    pub children: BTreeMap<Vec<u8>, OverlayChild>,
}

pub enum OverlayChild {
    /// Whiteout or symlink: masks any base file OR entire base directory subtree at this component.
    Hidden,
    /// Live regular file edited in-place (dirty_inodes, including write_chunked!), created,
    /// overwritten, or renamed into this path. Masks base entry and is scanned live.
    LiveFile { ino: InodeId, size: u64 },
    /// Base directory with overlaid/dirty descendants.
    PassthroughDir(OverlayDir),
    /// Newly created / recreated opaque directory (blocks all base descendants).
    OpaqueDir(OverlayDir),
    /// Bound subtree from directory rename OR SWAP_SUBTREE: masks old base at this component,
    /// queries LIVE `InodeKind::Dir.shard_id` (fresh even after advance_base!) at this prefix,
    /// AND applies `sub_overlay` to nested edits/deletes/swaps inside it!
    SubtreeRoot { shard_id: Hash256, sub_overlay: OverlayDir },
}
```

#### Exact Reachability & Precedence Guarantees
1. **Root-reachable only:** Ancestor walks use live `g.parent_of` and reject any `unlinked` inode or broken chain—automatically excluding detached descendants left behind by `swap_subtree` and unlinked open files!
2. **Exact `resolve_overlay_entry` precedence (never union `active` and `frozen`):** `active.entries` > `active.opaque_dirs` > `frozen.entries` > `frozen.opaque_dirs` > instantiated `dentries` (checking `dirty_inodes`!) > base `DirShard`.
3. **Post-`SNAPSHOT` Merkle-diff reuse:** When `index(base_root)` is absent but `last_indexed_root == Some(r_idx)` has a valid index, run metadata-only `diff_dir_trees(cas, r_idx, base_root)` (pruning equal `DirShard` hashes -> **0 unchanged blobs hydrated**!) and layer the few changed/deleted/added paths underneath `root_overlay`.
4. **Component-boundary `--prefix` & path filtering:** Walking `/`-separated components down `OverlayTree` ensures `src` never matches `src2/foo.rs`.
5. **Missing index behavior:** `candidates` NEVER silently hydrates blobs on an index miss—it returns either a metadata-only enumeration of all live regular files (`indexed: false`, `blobs_hydrated: 0`) or an error if `--require-index` is passed.

---

## 6. CLI, Daemon RPC & Operational Budgets

Added to `merklefsd` and `merklefs`:
- `merklefs ingest-dir <src_dir> --cas <dir> [--index] [--pin <name>]`
- `merklefs index --cas <dir> <root_id>` / `merklefs index --socket <sock> <mount_id>`
- `merklefs candidates <mount_id> <pattern> [-F] [-i] [--binary] [--prefix <dir>] [--null|-0] [--max-candidates N] [--require-index] [--json]`
- `merklefs grep <mount_id> <pattern> [-F] [-i] [--binary] [--prefix <dir>] [--max-matches N] [--max-hydrate-bytes N] [-l|--files-with-matches] [--json]`

Operational controls:
- `--max-hydrate-bytes` (default `256 MiB`) bounds total bytes hydrated during `grep` verification (preventing a no-match `FullScan` or huge `TOO_LARGE` text file from stalling the daemon); sets `budget_exceeded: true` explicitly when hit.
- Serialized daemon control RPC responses are capped at `12 MiB` (safely below `16 MiB` socket limit), setting `truncated: true`.
- Lossless byte paths/lines: JSON includes `path`/`line` (UTF-8 lossy) plus `path_b64`/`line_b64` whenever raw bytes are non-UTF-8; `candidates -0` emits raw NUL-delimited path bytes.

---

## 7. Verification & Benchmark Plan

1. **Unit, Validator & Differential Tests (`crates/merklefs-index`):**
   - Binary round-trip, deterministic builds, and strict validator rejection of corrupt header/CRC/alignment/overlapping postings/non-canonical LEB128/non-canonical or unsorted paths/`BINARY|TOO_LARGE`/forged `DocTable` vs `DirShard` tree.
   - Differential oracle (`reference_paths ⊆ candidates` and `grep == reference`) covering mixed-case literals, Unicode `-i` (`k`/`K`, `s`/`ſ`, `café`/`CAFÉ`), `-F`/`-F -i`, `foo.bar`, `ab+c`, `foo|bar`, `foo|`, `^`/`$` with CRLF, `foo\nbar`, `<3`-byte patterns, `Inline` (`<=4 KiB`), `Blob`, `ExtentShard` (`>16 MiB` + sparse holes), `TOO_LARGE` text, large `>4 MiB` binaries (0 hydration!), and `--binary`.
2. **Live Delta-Map & Remote Cold-CAS E2E Tests (`merklefs-fs` / `merklefs-cli`):**
   - Differential checks after: in-place `write`, chunked `write_chunked`, create, unlink, clean file `rename`, directory `rename` + nested edit, `rmdir` + opaque `mkdir`, `SWAP_SUBTREE` after inner edit + nested edit inside swapped tree, active override over `frozen`, unlinked open file exclusion, `--prefix src` vs `src2`, and post-`SNAPSHOT` Merkle-diff index reuse (0 unchanged blobs hydrated).
   - **Cold-CAS 100,000-file remote benchmark (`merklefs-casd` + cold `merklefsd` via `OP_GET_INDEX`):**
     - Includes inline files, blob files, AND large `>4 MiB` binary files + 5 needle files (`MERKLEFS_NEEDLE_42`).
     - Verify `merklefs candidates` hydrates **`0` file blobs**; `merklefs grep` hydrates **ONLY the `5` matching blobs** (skipping 99,995 files + large binaries!), and post-`SNAPSHOT` grep after editing 2 files still hydrates **0 unchanged blobs**!

---

## 8. Measured Results (Linux 6.18 Live Cold-CAS 100,002-File Benchmark)

**Dataset:** `100,002` files (`89,995` inline + `10,007` distinct `>4 KiB` CAS blobs + `2 × 5 MiB` binary files containing the needle bytes; `100.8 MiB` total), served over `merklefs-casd` Unix socket to a brand-new empty local CAS `merklefsd` mount.

| Operation | Latency | Blobs Hydrated (Remote) | Bytes Hydrated | Notes |
|---|---:|---:|---:|---|
| `ingest-dir --index` (100,002 files) | `1,404 ms` (index) | — | — | `14.8 MiB` `MKTG` v1 index (`binary_docs: 2`, `indexed_docs: 100,000`) |
| **1. Cold `merklefs candidates`** | `863 ms` | **`0`** | **`0 B`** | Streams `OP_GET_INDEX` + verifies full 100k-file `DocTable` vs Merkle tree |
| **2. Warm `merklefs candidates`** | **`0.36 ms`** (`360 µs`) | **`0`** | **`0 B`** | RAM-cached verified `MKTG` index |
| **3. Cold `merklefs grep`** | **`15.6 ms`** | **`5`** / 10,007 blobs | **`24.5 KiB`** | Hydrates **only** the 5 matching blobs (skips 99,995 files + 2×5 MiB binaries!) |
| **4. Warm `merklefs grep`** | **`0.52 ms`** (`521 µs`) | `0` | `24.5 KiB` | Local CAS cache hit |
| **5. Live FUSE write + `merklefs grep`** | **`0.42 ms`** (`417 µs`) | `0` | `24.6 KiB` | Instant live Delta-Map visibility (`6` matches: 5 base + 1 dirty) |
| **6. Post-`SNAPSHOT` `merklefs grep`** | **`0.55 ms`** (`546 µs`) | **`0`** | `24.5 KiB` | `used_merkle_diff: true`, `base_epoch: 2`, **0 unchanged blobs hydrated** |


