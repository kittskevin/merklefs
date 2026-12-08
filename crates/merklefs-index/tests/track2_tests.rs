//! Comprehensive Track 2 test suite covering:
//! 1. `MKTG` v1 binary round-trip, determinism, strict validator rejections, & anti-poisoning `DocTable` checks
//! 2. Sound regex-to-trigram planner & whole-buffer multiline verifier differential oracle
//!    (mixed-case, Unicode `-i`, `-F -i`, `foo.bar`, `ab+c`, CRLF `$`, `foo\nbar`, Inline/Blob/Chunked/Binary/TOO_LARGE)
//! 3. Live Delta-Map mutation matrix (in-place write, chunked write, create, unlink, clean rename,
//!    dir rename + nested edit, opaque `rmdir`+`mkdir`, `SWAP_SUBTREE` + detached old dirty + inner edit,
//!    active over `frozen`, unlinked open file, component `--prefix`, post-`SNAPSHOT` Merkle-diff reuse)
//! 4. Remote cold-CAS zero-hydration E2E over `merklefs-cas-rpc` `OP_GET_INDEX` + GC sweep of orphaned indexes

use std::collections::{BTreeMap, BTreeSet};
use std::fs;
use std::sync::Arc;

use merklefs_cas::{CasConfig, CasStore, NoopFetcher, ObjectFetcher};
use merklefs_cas_rpc::{CasRpcClient, CasRpcServer, ClientConfig, RpcEndpoint, ServerConfig};
use merklefs_delta::{InodeId, ROOT_INO};
use merklefs_format::{
    build_prolly_dir, DirEntryInput, EntryKind, ExtentShardBuilder, Hash256, DEFAULT_CHUNK_SIZE,
};
use merklefs_fs::{ingest_dir, MountConfig, MountInstance};
use merklefs_index::{
    build_trigram_index, compile_query, read_merkle_file_bytes, verify_doc_table_against_tree,
    DocInput, IndexError, QueryPlan, SearchEngine, SearchOptions, TrigramIndexCache,
    ValidatedTrigramIndex, BINARY_SNIFF_BYTES, DEFAULT_MAX_INDEXED_FILE_BYTES, DOC_FLAG_BINARY,
    DOC_FLAG_CHUNKED, DOC_FLAG_INLINE, DOC_FLAG_TOO_LARGE,
};
use tempfile::TempDir;

/// Brute-force reference oracle walking the live `MountInstance` via `opendir`/`lookup`/`read_file_bytes`!
fn brute_force_grep_mount(
    mount: &MountInstance,
    pattern: &str,
    opts: &SearchOptions,
) -> (BTreeSet<String>, Vec<(String, u64, String)>) {
    let (_plan, re) = compile_query(pattern, opts).unwrap();
    let norm_prefix = opts
        .path_prefix
        .as_deref()
        .and_then(|p| merklefs_index::normalize_prefix(p).unwrap());

    let mut files: BTreeMap<Vec<u8>, InodeId> = BTreeMap::new();
    walk_live_mount(mount, ROOT_INO, &[], &mut files);

    let mut match_paths = BTreeSet::new();
    let mut matches = Vec::new();
    for (rel, ino) in files {
        if let Some(ref pre) = norm_prefix {
            if !merklefs_index::path_matches_prefix(&rel, pre) {
                continue;
            }
        }
        let Some((buf, _)) = mount.read_file_bytes(ino, 64 * 1024 * 1024).unwrap() else {
            continue;
        };
        if !opts.include_binary && buf[..buf.len().min(BINARY_SNIFF_BYTES)].contains(&0) {
            continue;
        }
        let mut line_no = 1u64;
        let mut scan_pos = 0usize;
        let mut last_line = None;
        for m in re.find_iter(&buf) {
            let start = m.start();
            while scan_pos < start {
                if buf[scan_pos] == b'\n' {
                    line_no += 1;
                }
                scan_pos += 1;
            }
            if last_line == Some(line_no) {
                continue;
            }
            last_line = Some(line_no);
            let line_start = buf[..start]
                .iter()
                .rposition(|&b| b == b'\n')
                .map(|i| i + 1)
                .unwrap_or(0);
            let end_anchor = if m.end() > m.start() {
                m.end() - 1
            } else {
                m.start()
            };
            let mut line_end = buf[end_anchor..]
                .iter()
                .position(|&b| b == b'\n')
                .map(|i| end_anchor + i)
                .unwrap_or(buf.len());
            if line_end > line_start && buf[line_end - 1] == b'\r' {
                line_end -= 1;
            }
            let p_str = String::from_utf8_lossy(&rel).into_owned();
            let l_str = String::from_utf8_lossy(&buf[line_start..line_end]).into_owned();
            match_paths.insert(p_str.clone());
            matches.push((p_str, line_no, l_str));
        }
    }
    (match_paths, matches)
}

fn walk_live_mount(
    mount: &MountInstance,
    dir_ino: InodeId,
    prefix: &[u8],
    out: &mut BTreeMap<Vec<u8>, InodeId>,
) {
    let dh = mount.opendir(dir_ino).unwrap();
    let entries = dh.read_from_cookie(0, 100_000);
    for ent in entries {
        if ent.name == b"." || ent.name == b".." {
            continue;
        }
        let mut rel = Vec::new();
        if !prefix.is_empty() {
            rel.extend_from_slice(prefix);
            rel.push(b'/');
        }
        rel.extend_from_slice(&ent.name);
        match ent.kind {
            EntryKind::Dir => {
                let (cino, _) = mount.lookup(dir_ino, &ent.name).unwrap();
                walk_live_mount(mount, cino, &rel, out);
            }
            EntryKind::File => {
                let (cino, _) = mount.lookup(dir_ino, &ent.name).unwrap();
                out.insert(rel, cino);
            }
            _ => {}
        }
    }
}

fn assert_matches_oracle(
    engine: &SearchEngine,
    mount: &MountInstance,
    pattern: &str,
    opts: &SearchOptions,
    label: &str,
) {
    let (ref_paths, ref_matches) = brute_force_grep_mount(mount, pattern, opts);
    let cand = engine.candidates(mount, pattern, opts).unwrap();
    let cand_paths: BTreeSet<String> = cand.candidates.iter().map(|c| c.path.clone()).collect();
    for rp in &ref_paths {
        assert!(
            cand_paths.contains(rp),
            "[{label}] candidates missed reference matching path '{rp}' for pattern '{pattern}' (candidates={cand_paths:?})"
        );
    }

    let grep = engine.grep(mount, pattern, opts).unwrap();
    let got_matches: Vec<(String, u64, String)> = grep
        .matches
        .iter()
        .map(|m| (m.path.clone(), m.line_number, m.line.clone()))
        .collect();
    assert_eq!(
        got_matches, ref_matches,
        "[{label}] grep mismatch for pattern '{pattern}'"
    );
}

fn patch_crc(buf: &mut [u8]) {
    let mut crc = crc32c::crc32c(&buf[0..76]);
    crc = crc32c::crc32c_append(crc, &[0u8; 4]);
    crc = crc32c::crc32c_append(crc, &buf[80..]);
    buf[76..80].copy_from_slice(&crc.to_le_bytes());
}

#[test]
fn mktg_format_roundtrip_and_strict_validator_rejections() {
    let target = Hash256([0xAB; 32]);
    let docs = vec![
        DocInput {
            target_id: Hash256([1; 32]),
            file_size: 12,
            doc_flags: DOC_FLAG_INLINE,
            rel_path: b"a/one.rs".to_vec(),
        },
        DocInput {
            target_id: Hash256([2; 32]),
            file_size: 8192,
            doc_flags: 0,
            rel_path: b"b/two.rs".to_vec(),
        },
    ];
    let postings = vec![(*b"abc", vec![0, 1]), (*b"xyz", vec![1])];
    let raw = ValidatedTrigramIndex::encode(target, DEFAULT_MAX_INDEXED_FILE_BYTES, &docs, &postings)
        .unwrap();
    // Deterministic byte-for-byte encoding.
    let raw2 =
        ValidatedTrigramIndex::encode(target, DEFAULT_MAX_INDEXED_FILE_BYTES, &docs, &postings)
            .unwrap();
    assert_eq!(raw, raw2);

    let parsed = ValidatedTrigramIndex::parse_and_validate(raw.clone(), Some(target)).unwrap();
    assert_eq!(parsed.doc_count(), 2);
    assert_eq!(parsed.trigram_count(), 2);
    assert_eq!(parsed.doc(0).rel_path, b"a/one.rs");
    let ent = parsed.lookup_trigram(*b"abc").unwrap();
    assert_eq!(parsed.decode_postings(ent).unwrap(), vec![0, 1]);

    // 1. Corrupt CRC
    let mut bad = raw.clone();
    bad[0] ^= 0xFF;
    assert!(ValidatedTrigramIndex::parse_and_validate(bad, Some(target)).is_err());

    // 2. Wrong target_shard_id
    assert!(matches!(
        ValidatedTrigramIndex::parse_and_validate(raw.clone(), Some(Hash256([0xCD; 32]))),
        Err(IndexError::TargetShardMismatch { .. })
    ));

    // 3. Unknown header flags
    let mut bad_flags = raw.clone();
    bad_flags[6..8].copy_from_slice(&0x0003u16.to_le_bytes());
    patch_crc(&mut bad_flags);
    assert!(ValidatedTrigramIndex::parse_and_validate(bad_flags, Some(target)).is_err());

    // 4. Both BINARY and TOO_LARGE rejected at encode & parse
    let mut bad_doc_flags = raw.clone();
    let doc_records_off = u32::from_le_bytes(raw[52..56].try_into().unwrap()) as usize;
    bad_doc_flags[doc_records_off + 40] = DOC_FLAG_BINARY | DOC_FLAG_TOO_LARGE;
    patch_crc(&mut bad_doc_flags);
    assert!(ValidatedTrigramIndex::parse_and_validate(bad_doc_flags, Some(target)).is_err());

    // 5. Overlapping/aliased posting slices rejected
    let mut aliased = raw.clone();
    let trigrams_off = u32::from_le_bytes(raw[56..60].try_into().unwrap()) as usize;
    // Point second trigram's post_off back to 0 (overlapping first trigram)
    aliased[trigrams_off + 12 + 4..trigrams_off + 12 + 8].copy_from_slice(&0u32.to_le_bytes());
    patch_crc(&mut aliased);
    assert!(ValidatedTrigramIndex::parse_and_validate(aliased, Some(target)).is_err());

    // 6. Non-canonical path (`../etc/passwd`) rejected
    assert!(ValidatedTrigramIndex::encode(
        target,
        DEFAULT_MAX_INDEXED_FILE_BYTES,
        &[DocInput {
            target_id: Hash256([3; 32]),
            file_size: 5,
            doc_flags: DOC_FLAG_INLINE,
            rel_path: b"../etc/passwd".to_vec(),
        }],
        &[],
    )
    .is_err());

    // 7. Non-canonical overlong LEB128 (`0x80, 0x00`) & zero delta after first doc rejected
    let mut overlong = raw.clone();
    let postings_off = u32::from_le_bytes(raw[60..64].try_into().unwrap()) as usize;
    // Replace first posting list `[0, 1]` (2 bytes: 0x00, 0x01) with `[0x80, 0x00]` (overlong 0!)
    overlong[postings_off] = 0x80;
    overlong[postings_off + 1] = 0x00;
    patch_crc(&mut overlong);
    assert!(ValidatedTrigramIndex::parse_and_validate(overlong, Some(target)).is_err());

    let mut zero_delta = raw.clone();
    // `[0x00, 0x00]` -> second delta is 0!
    zero_delta[postings_off] = 0x00;
    zero_delta[postings_off + 1] = 0x00;
    patch_crc(&mut zero_delta);
    assert!(ValidatedTrigramIndex::parse_and_validate(zero_delta, Some(target)).is_err());
}

#[test]
fn anti_poisoning_doctable_check_rejects_omitted_or_forged_docs() {
    let tmp = TempDir::new().unwrap();
    let src = tmp.path().join("src");
    fs::create_dir_all(&src).unwrap();
    fs::write(src.join("secret.rs"), b"const SECRET_TOKEN: &str = \"needle\";\n").unwrap();
    fs::write(src.join("visible.rs"), b"fn hello() {}\n").unwrap();

    let cas = CasStore::open(CasConfig::new(tmp.path().join("cas")), Arc::new(NoopFetcher)).unwrap();
    let rep = ingest_dir(&cas, &src).unwrap();
    let (valid_idx, _) =
        build_trigram_index(&cas, rep.root_shard_id, DEFAULT_MAX_INDEXED_FILE_BYTES).unwrap();
    verify_doc_table_against_tree(&cas, rep.root_shard_id, &valid_idx).unwrap();

    // Forge an index with valid CRC32C and matching target_shard_id that omits `secret.rs`!
    let d1 = valid_idx.doc(1);
    let forged_bytes = ValidatedTrigramIndex::encode(
        rep.root_shard_id,
        DEFAULT_MAX_INDEXED_FILE_BYTES,
        &[DocInput {
            target_id: d1.target_id,
            file_size: d1.file_size,
            doc_flags: d1.doc_flags,
            rel_path: d1.rel_path.to_vec(),
        }],
        &[],
    )
    .unwrap();
    let forged =
        ValidatedTrigramIndex::parse_and_validate(forged_bytes, Some(rep.root_shard_id)).unwrap();
    assert!(matches!(
        verify_doc_table_against_tree(&cas, rep.root_shard_id, &forged),
        Err(IndexError::DocTableMismatch(_))
    ));
}

#[test]
fn planner_soundness_and_differential_regex_unicode_crlf_chunked_binary() {
    let tmp = TempDir::new().unwrap();
    let src = tmp.path().join("repo");
    fs::create_dir_all(src.join("src")).unwrap();
    fs::create_dir_all(src.join("src2")).unwrap();

    // 1. Inline files (<= 4 KiB): mixed-case, Unicode folds, CRLF, multiline, 2-byte file
    fs::write(src.join("src/app.rs"), b"fn getUserId() { let x = \"fooXbar\"; }\r\nlet y = \"abbc\";\r\n").unwrap();
    fs::write(src.join("src/unicode.txt"), "Kilo meters and ſhort CAFÉ\nfoo\nbar\n".as_bytes()).unwrap();
    fs::write(src.join("src/tiny.txt"), b"fn").unwrap();
    fs::write(src.join("src2/other.rs"), b"fn getUserId() {}\n").unwrap();

    // 2. Normal blob file (> 4 KiB)
    let mut blob_data = vec![b'a'; 8192];
    blob_data.extend_from_slice(b"\nMARKER_BLOB_HIT\n");
    fs::write(src.join("src/blob.txt"), &blob_data).unwrap();

    // 3. Large text file (> custom 32 KiB max_indexed_file_bytes -> DOC_FLAG_TOO_LARGE!)
    let mut big_text = vec![b'z'; 40 * 1024];
    big_text.extend_from_slice(b"\nTOO_LARGE_TEXT_NEEDLE\n");
    fs::write(src.join("src/large_text.log"), &big_text).unwrap();

    // 4. Large binary file (> 32 KiB with NUL in first 8 KiB -> DOC_FLAG_BINARY, NOT TOO_LARGE!)
    let mut big_bin = vec![0u8; 40 * 1024];
    big_bin[20_000..20_018].copy_from_slice(b"BINARY_HIDDEN_WORD");
    fs::write(src.join("src/weights.bin"), &big_bin).unwrap();

    // 5. > 16 MiB chunked file (ExtentShard!) containing a match near the end
    let mut chunked = vec![b'q'; 17 * 1024 * 1024];
    let tail_pos = chunked.len() - 64;
    chunked[tail_pos..tail_pos + 18].copy_from_slice(b"\nCHUNKED_TEXT_HIT\n");
    fs::write(src.join("src/huge.txt"), &chunked).unwrap();

    let cas = CasStore::open(CasConfig::new(tmp.path().join("cas")), Arc::new(NoopFetcher)).unwrap();
    let rep = ingest_dir(&cas, &src).unwrap();
    assert_eq!(rep.files_chunked, 1);

    // Build index with max_indexed_file_bytes = 32 KiB so large_text.log & huge.txt are TOO_LARGE
    // while weights.bin MUST be classified DOC_FLAG_BINARY!
    let (idx, stats) = build_trigram_index(&cas, rep.root_shard_id, 32 * 1024).unwrap();
    assert_eq!(stats.binary_docs, 1, "weights.bin must be classified DOC_FLAG_BINARY");
    assert_eq!(stats.too_large_docs, 2, "large_text.log & huge.txt must be DOC_FLAG_TOO_LARGE");
    for i in 0..idx.doc_count() {
        let d = idx.doc(i);
        if d.rel_path == b"src/weights.bin" {
            assert_ne!(d.doc_flags & DOC_FLAG_BINARY, 0);
            assert_eq!(d.doc_flags & DOC_FLAG_TOO_LARGE, 0);
        } else if d.rel_path == b"src/huge.txt" {
            assert_ne!(d.doc_flags & DOC_FLAG_CHUNKED, 0);
            assert_ne!(d.doc_flags & DOC_FLAG_TOO_LARGE, 0);
        }
    }

    let mount = MountInstance::new(
        MountConfig {
            mount_id: "m1".into(),
            root_shard_id: rep.root_shard_id,
            scratch_root: tmp.path().join("scratch"),
            read_only: false,
        },
        Arc::clone(&cas),
    )
    .unwrap();
    let cache = TrigramIndexCache::new();
    cache.insert_verified(rep.root_shard_id, Arc::new(idx));
    let engine = SearchEngine::new(cache);

    // Verify planner algebra edge cases directly
    let (p_empty_branch, _) = compile_query("foo|", &SearchOptions::default()).unwrap();
    assert_eq!(p_empty_branch, QueryPlan::FullScan);
    let (p_rep, _) = compile_query("ab+c", &SearchOptions::default()).unwrap();
    assert_eq!(p_rep, QueryPlan::FullScan, "ab+c must NOT glue into trigram 'abc'!");

    // Differential tests against brute-force oracle across ALL tricky patterns!
    let cases: Vec<(&str, bool, bool, bool, Option<&[u8]>, &str)> = vec![
        ("getUserId", false, false, false, None, "mixed-case literal"),
        ("getuserid", false, true, false, None, "ascii -i"),
        ("kilo", false, true, false, None, "unicode -i Kelvin U+212A"),
        ("short", false, true, false, None, "unicode -i long-s U+017F"),
        ("café", false, true, false, None, "unicode -i accented"),
        ("café", true, true, false, None, "fixed-string -F -i unicode"),
        ("foo.bar", false, false, false, None, "concat across dot"),
        ("ab+c", false, false, false, None, "concat across repetition"),
        ("foo\\nbar", false, false, false, None, "multiline regex"),
        ("abbc\";$", false, false, false, None, "CRLF end-of-line anchor"),
        ("fn", false, false, false, None, "2-byte pattern hitting 2-byte tiny.txt"),
        ("MARKER_BLOB_HIT|TOO_LARGE_TEXT_NEEDLE", false, false, false, None, "alternation blob + TOO_LARGE"),
        ("CHUNKED_TEXT_HIT", false, false, false, None, "17 MiB chunked ExtentShard match"),
        ("getUserId", false, false, false, Some(b"src"), "prefix src must NOT match src2"),
        ("BINARY_HIDDEN_WORD", false, false, false, None, "binary skipped by default"),
        ("BINARY_HIDDEN_WORD", false, false, true, None, "binary found with --binary"),
    ];

    for (pat, fixed, icase, bin, prefix, label) in cases {
        let mut opts = SearchOptions::default();
        opts.fixed_strings = fixed;
        opts.ignore_case = icase;
        opts.include_binary = bin;
        opts.path_prefix = prefix.map(|p| p.to_vec());
        assert_matches_oracle(&engine, &mount, pat, &opts, label);
    }

    // Confirm weights.bin is NOT in candidates for normal text grep!
    let c = engine
        .candidates(&mount, "BINARY_HIDDEN_WORD", &SearchOptions::default())
        .unwrap();
    assert!(!c.candidates.iter().any(|x| x.path == "src/weights.bin"));
}

#[test]
fn delta_map_live_consistency_matrix_and_post_snapshot_merkle_diff() {
    let tmp = TempDir::new().unwrap();
    let src = tmp.path().join("base");
    fs::create_dir_all(src.join("src")).unwrap();
    fs::create_dir_all(src.join("src2")).unwrap();
    fs::create_dir_all(src.join("olddir")).unwrap();
    fs::create_dir_all(src.join("vendor")).unwrap();

    fs::write(src.join("src/edit_me.rs"), b"OLD_NEEDLE_LINE\n").unwrap();
    fs::write(src.join("src/unlink_me.rs"), b"GONE_NEEDLE_LINE\n").unwrap();
    fs::write(src.join("src/clean_rename.rs"), b"MOVED_CLEAN_NEEDLE\n").unwrap();
    fs::write(src.join("src2/keep.rs"), b"SRC2_NEEDLE\n").unwrap();
    fs::write(src.join("olddir/a.rs"), b"OPAQUE_SHADOWED_NEEDLE\n").unwrap();
    fs::write(src.join("vendor/old.c"), b"OLD_VENDOR_NEEDLE\n").unwrap();

    // Alternate subtree for SWAP_SUBTREE
    let swap_src = tmp.path().join("vendor_v2");
    fs::create_dir_all(&swap_src).unwrap();
    fs::write(swap_src.join("new.c"), b"SWAPPED_VENDOR_NEEDLE\n").unwrap();
    fs::write(swap_src.join("sub_edit.c"), b"SWAP_INNER_BEFORE\n").unwrap();

    let cas = CasStore::open(CasConfig::new(tmp.path().join("cas")), Arc::new(NoopFetcher)).unwrap();
    let base_rep = ingest_dir(&cas, &src).unwrap();
    let swap_rep = ingest_dir(&cas, &swap_src).unwrap();
    build_trigram_index(&cas, base_rep.root_shard_id, DEFAULT_MAX_INDEXED_FILE_BYTES).unwrap();
    build_trigram_index(&cas, swap_rep.root_shard_id, DEFAULT_MAX_INDEXED_FILE_BYTES).unwrap();

    let mount = MountInstance::new(
        MountConfig {
            mount_id: "delta-test".into(),
            root_shard_id: base_rep.root_shard_id,
            scratch_root: tmp.path().join("scratch"),
            read_only: false,
        },
        Arc::clone(&cas),
    )
    .unwrap();
    let engine = SearchEngine::new(TrigramIndexCache::new());
    let opts = SearchOptions::default();

    // 1. In-place edit (sets dirty_inodes ONLY, no active.entries!)
    let (src_ino, _) = mount.lookup(ROOT_INO, b"src").unwrap();
    let (edit_ino, _) = mount.lookup(src_ino, b"edit_me.rs").unwrap();
    mount.setattr(edit_ino, None, Some(0), None).unwrap();
    mount.write(edit_ino, 0, b"NEW_EDITED_NEEDLE\n").unwrap();
    assert_matches_oracle(&engine, &mount, "OLD_NEEDLE_LINE", &opts, "in-place edit old removed");
    assert_matches_oracle(&engine, &mount, "NEW_EDITED_NEEDLE", &opts, "in-place edit new found");

    // 2. Unlink base file (while holding an open handle -> unlinked open file MUST NOT appear!)
    let (unlink_ino, _) = mount.lookup(src_ino, b"unlink_me.rs").unwrap();
    let _held_handle = mount.open_handle(unlink_ino, false, false).unwrap();
    mount.unlink(src_ino, b"unlink_me.rs").unwrap();
    assert_matches_oracle(&engine, &mount, "GONE_NEEDLE_LINE", &opts, "unlinked open file excluded");

    // 3. Clean file rename (not dirty scratch!)
    mount.rename(src_ino, b"clean_rename.rs", src_ino, b"renamed_clean.rs").unwrap();
    assert_matches_oracle(&engine, &mount, "MOVED_CLEAN_NEEDLE", &opts, "clean file renamed");

    // 4. Directory rename (`src` -> `lib`) + nested edit inside `lib/`!
    mount.rename(ROOT_INO, b"src", ROOT_INO, b"lib").unwrap();
    let (lib_ino, _) = mount.lookup(ROOT_INO, b"lib").unwrap();
    let (new_f, _) = mount.create(lib_ino, b"added_in_lib.rs", 0o644).unwrap();
    mount.write(new_f, 0, b"NESTED_IN_RENAMED_DIR\n").unwrap();
    assert_matches_oracle(&engine, &mount, "NEW_EDITED_NEEDLE", &opts, "dir rename preserves edited file");
    assert_matches_oracle(&engine, &mount, "MOVED_CLEAN_NEEDLE", &opts, "dir rename preserves clean file");
    assert_matches_oracle(&engine, &mount, "NESTED_IN_RENAMED_DIR", &opts, "nested create in renamed dir");

    // 5. Opaque directory (`rmdir olddir && mkdir olddir && create olddir/fresh.rs`)
    let (olddir_ino, _) = mount.lookup(ROOT_INO, b"olddir").unwrap();
    mount.unlink(olddir_ino, b"a.rs").unwrap();
    mount.rmdir(ROOT_INO, b"olddir").unwrap();
    let (new_olddir, _) = mount.mkdir(ROOT_INO, b"olddir", 0o755).unwrap();
    let (fresh_ino, _) = mount.create(new_olddir, b"fresh.rs", 0o644).unwrap();
    mount.write(fresh_ino, 0, b"FRESH_OPAQUE_NEEDLE\n").unwrap();
    assert_matches_oracle(&engine, &mount, "OPAQUE_SHADOWED_NEEDLE", &opts, "opaque dir shadows base");
    assert_matches_oracle(&engine, &mount, "FRESH_OPAQUE_NEEDLE", &opts, "opaque dir shows fresh file");

    // 6. Edit inside `vendor/old.c`, THEN `SWAP_SUBTREE vendor <v2>`, THEN edit inside swapped `vendor/sub_edit.c`!
    let (vendor_ino, _) = mount.lookup(ROOT_INO, b"vendor").unwrap();
    let (old_c, _) = mount.lookup(vendor_ino, b"old.c").unwrap();
    mount.write(old_c, 0, b"DETACHED_GHOST_NEEDLE\n").unwrap();
    mount.swap_subtree(&[b"vendor"], swap_rep.root_shard_id).unwrap();
    let (vendor_new_ino, _) = mount.lookup(ROOT_INO, b"vendor").unwrap();
    let (sub_edit_ino, _) = mount.lookup(vendor_new_ino, b"sub_edit.c").unwrap();
    mount.setattr(sub_edit_ino, None, Some(0), None).unwrap();
    mount.write(sub_edit_ino, 0, b"SWAP_INNER_AFTER\n").unwrap();
    assert_matches_oracle(&engine, &mount, "DETACHED_GHOST_NEEDLE", &opts, "detached old dirty must NOT leak");
    assert_matches_oracle(&engine, &mount, "OLD_VENDOR_NEEDLE", &opts, "old vendor masked by swap");
    assert_matches_oracle(&engine, &mount, "SWAPPED_VENDOR_NEEDLE", &opts, "new vendor found via swap");
    assert_matches_oracle(&engine, &mount, "SWAP_INNER_BEFORE", &opts, "inner edit shadows swapped base");
    assert_matches_oracle(&engine, &mount, "SWAP_INNER_AFTER", &opts, "inner edit inside swapped tree found");

    // 7. Seal frozen layer, then override frozen entry in active (active wins over frozen!)
    let (frozen_f, _) = mount.create(ROOT_INO, b"frozen_then_deleted.rs", 0o644).unwrap();
    mount.write(frozen_f, 0, b"FROZEN_DELETED_NEEDLE\n").unwrap();
    let frozen = mount.seal_snapshot().unwrap();
    mount.unlink(ROOT_INO, b"frozen_then_deleted.rs").unwrap();
    assert_matches_oracle(&engine, &mount, "FROZEN_DELETED_NEEDLE", &opts, "active unlink beats frozen");

    // Complete snapshot + advance_base -> now base_root != initial indexed root!
    let plan = merklefs_fs::snapshot::materialize_snapshot(&cas, &frozen).unwrap();
    assert!(mount.advance_base(plan).unwrap());

    // 8. Post-SNAPSHOT Merkle-diff reuse: base_root is unindexed, but last_indexed_root IS indexed!
    let post_grep = engine.grep(&mount, "SRC2_NEEDLE", &opts).unwrap();
    assert!(
        post_grep.stats.used_merkle_diff,
        "post-SNAPSHOT grep MUST reuse last_indexed_root via metadata-only Merkle diff!"
    );
    assert_matches_oracle(&engine, &mount, "SRC2_NEEDLE", &opts, "post-snapshot unchanged file");
    assert_matches_oracle(&engine, &mount, "NEW_EDITED_NEEDLE", &opts, "post-snapshot edited file");
    assert_matches_oracle(&engine, &mount, "SWAPPED_VENDOR_NEEDLE", &opts, "post-snapshot swapped file");
    assert_matches_oracle(&engine, &mount, "FROZEN_DELETED_NEEDLE", &opts, "post-snapshot active-deleted file");
}

#[test]
fn remote_cold_cas_zero_hydration_and_gc_sweep() {
    let tmp = TempDir::new().unwrap();
    let repo_dir = tmp.path().join("repo");
    fs::create_dir_all(&repo_dir).unwrap();

    // Create 500 distinct blob files (> 4 KiB each so they are real CAS blobs, not inline!) + 5 needles + 1 large binary.
    let mut pad = vec![b'x'; 5000];
    pad.push(b'\n');
    for i in 0..500usize {
        let dir = repo_dir.join(format!("pkg_{:02}", i / 50));
        fs::create_dir_all(&dir).unwrap();
        let mut content = pad.clone();
        content.extend_from_slice(format!("// distinct module {i}\n").as_bytes());
        if i % 100 == 0 {
            content.extend_from_slice(format!("let hit_{i} = \"MERKLEFS_NEEDLE_42_FOUND\";\n").as_bytes());
        }
        fs::write(dir.join(format!("mod_{i:04}.rs")), &content).unwrap();
    }
    let mut bin = vec![0u8; 64 * 1024];
    bin[100..124].copy_from_slice(b"MERKLEFS_NEEDLE_42_FOUND");
    fs::write(repo_dir.join("large_binary.bin"), &bin).unwrap();

    // Server CAS: ingest + build trusted MKTG v1 index
    let srv_cas = CasStore::open(CasConfig::new(tmp.path().join("srv_cas")), Arc::new(NoopFetcher)).unwrap();
    let rep = ingest_dir(&srv_cas, &repo_dir).unwrap();
    assert_eq!(rep.files_blob, 501);
    let (_, idx_stats) =
        build_trigram_index(&srv_cas, rep.root_shard_id, DEFAULT_MAX_INDEXED_FILE_BYTES).unwrap();
    assert_eq!(idx_stats.binary_docs, 1);

    let sock = tmp.path().join("casd.sock");
    let srv = CasRpcServer::start(
        ServerConfig::new(RpcEndpoint::Unix(sock.clone())),
        Arc::clone(&srv_cas),
    )
    .unwrap();

    // Cold client CAS (brand-new EMPTY local CAS!)
    let client = CasRpcClient::new(ClientConfig::new(RpcEndpoint::Unix(sock)));
    let cold_cas = CasStore::open(
        CasConfig::new(tmp.path().join("cold_cas")),
        Arc::clone(&client) as Arc<dyn ObjectFetcher>,
    )
    .unwrap();
    let mount = MountInstance::new(
        MountConfig {
            mount_id: "cold-sandbox".into(),
            root_shard_id: rep.root_shard_id,
            scratch_root: tmp.path().join("cold_scratch"),
            read_only: false,
        },
        Arc::clone(&cold_cas),
    )
    .unwrap();
    let engine = SearchEngine::new(TrigramIndexCache::new());
    let opts = SearchOptions::default();

    // 1. `candidates` on cold mount: downloads MKTG index via OP_GET_INDEX + DirShard metadata,
    //    hydrates **0** file blobs!
    let c = engine.candidates(&mount, "MERKLEFS_NEEDLE_42_FOUND", &opts).unwrap();
    assert!(c.stats.indexed);
    assert_eq!(c.stats.remote_blob_faults, 0, "candidates MUST hydrate 0 blobs!");
    assert_eq!(c.stats.blobs_opened, 0);
    assert_eq!(c.candidates.len(), 5);

    // 2. `grep` on cold mount: hydrates **ONLY the 5 matching blobs** out of 501!
    let g = engine.grep(&mount, "MERKLEFS_NEEDLE_42_FOUND", &opts).unwrap();
    assert!(g.stats.indexed);
    assert_eq!(g.matches.len(), 5);
    assert_eq!(
        g.stats.remote_blob_faults, 5,
        "grep MUST hydrate ONLY the 5 matching blobs (not 501!)"
    );

    // 3. Edit 1 local file + SNAPSHOT -> Merkle-diff grep hydrates **0** unchanged blobs!
    let (new_f, _) = mount.create(ROOT_INO, b"agent_edit.rs", 0o644).unwrap();
    mount.write(new_f, 0, b"MERKLEFS_NEEDLE_42_FOUND\n").unwrap();
    mount.snapshot(None).unwrap();
    let g2 = engine.grep(&mount, "MERKLEFS_NEEDLE_42_FOUND", &opts).unwrap();
    assert!(g2.stats.used_merkle_diff);
    assert_eq!(g2.matches.len(), 6);
    assert_eq!(g2.stats.remote_blob_faults, 0, "post-snapshot diff MUST hydrate 0 unchanged blobs!");

    // 4. Verify GC sweep removes orphaned indexes when root is unpinned!
    let gc_cas = CasStore::open(CasConfig::new(tmp.path().join("gc_cas")), Arc::new(NoopFetcher)).unwrap();
    let fake_root = Hash256([0x42; 32]);
    let dummy_idx = ValidatedTrigramIndex::encode(fake_root, DEFAULT_MAX_INDEXED_FILE_BYTES, &[], &[]).unwrap();
    gc_cas.put_trigram_index_local(fake_root, &dummy_idx).unwrap();
    assert!(gc_cas.try_get_local_trigram_index(fake_root).is_some());
    let gc_rep = gc_cas.gc_sweep(&[]).unwrap();
    assert!(gc_rep.evicted_objects >= 2, "GC must sweep orphaned index pointer + blob");
    assert!(gc_cas.try_get_local_trigram_index(fake_root).is_none());

    drop(srv);
}

#[test]
fn read_tree_entry_bytes_reads_shrunk_then_extended_chunked_file_completely() {
    let tmp = TempDir::new().unwrap();
    let cas = CasStore::open(CasConfig::new(tmp.path().join("cas")), Arc::new(NoopFetcher)).unwrap();

    let cs = DEFAULT_CHUNK_SIZE as usize;
    let cs_u64 = cs as u64;
    let init_size = cs_u64 * 3;
    let c0 = cas.put_blob_bytes_local(&vec![b'A'; cs]).unwrap();
    let c1 = cas.put_blob_bytes_local(&vec![b'B'; cs]).unwrap();
    let c2 = cas.put_blob_bytes_local(&vec![b'C'; cs]).unwrap();
    let (ext_id, ext_bytes) =
        ExtentShardBuilder::encode(init_size, DEFAULT_CHUNK_SIZE, &[c0, c1, c2]).unwrap();
    cas.put_extent_shard_local(ext_bytes).unwrap();

    let root = build_prolly_dir(
        &[DirEntryInput::file_chunked(
            b"shrunk.bin".to_vec(),
            0o644,
            init_size,
            1,
            ext_id,
        )],
        cas.as_ref(),
    )
    .unwrap();

    let mnt = MountInstance::new(
        MountConfig {
            mount_id: "idx-chunked".into(),
            root_shard_id: root,
            scratch_root: tmp.path().join("scratch"),
            read_only: false,
        },
        Arc::clone(&cas),
    )
    .unwrap();

    let (ino, _) = mnt.lookup(ROOT_INO, b"shrunk.bin").unwrap();
    let shrink_size = cs_u64 + 2048;
    let tail_off = cs_u64 * 2 + 128;
    let tail_marker = b"TAIL_AFTER_GAP";
    let final_size = tail_off + tail_marker.len() as u64;

    mnt.setattr(ino, None, Some(shrink_size), None).unwrap();
    mnt.write(ino, tail_off, tail_marker).unwrap();
    let snap = mnt.snapshot(None).unwrap();

    let (bytes, truncated, _, _) =
        read_merkle_file_bytes(&cas, snap.new_root_shard_id, b"shrunk.bin", final_size as usize + 64)
            .unwrap()
            .expect("shrunk.bin must exist in snapshot");
    assert!(!truncated);
    assert_eq!(bytes.len(), final_size as usize);
    assert!(bytes[..cs].iter().all(|&b| b == b'A'));
    assert!(bytes[cs..shrink_size as usize].iter().all(|&b| b == b'B'));
    assert!(bytes[shrink_size as usize..tail_off as usize].iter().all(|&b| b == 0));
    assert_eq!(&bytes[tail_off as usize..], tail_marker);
}

#[test]
fn read_tree_entry_bytes_zero_pads_legacy_short_interior_chunk_and_continues() {
    let tmp = TempDir::new().unwrap();
    let cas = CasStore::open(CasConfig::new(tmp.path().join("cas")), Arc::new(NoopFetcher)).unwrap();

    // Construct a legacy ExtentShard directly where interior chunk 0 is physically shorter (100 B)
    // than `chunk_size` (4 MiB), followed by chunk 1 containing a trailing marker.
    let cs = DEFAULT_CHUNK_SIZE as usize;
    let short_c0 = cas.put_blob_bytes_local(&vec![b'A'; 100]).unwrap();
    let marker = b"AFTER_SHORT_INTERIOR_CHUNK";
    let c1 = cas.put_blob_bytes_local(marker).unwrap();
    let logical_size = (cs + marker.len()) as u64;

    let (ext_id, ext_bytes) =
        ExtentShardBuilder::encode(logical_size, DEFAULT_CHUNK_SIZE, &[short_c0, c1]).unwrap();
    cas.put_extent_shard_local(ext_bytes).unwrap();
    let root = build_prolly_dir(
        &[DirEntryInput::file_chunked(
            b"legacy_short.bin".to_vec(),
            0o644,
            logical_size,
            1,
            ext_id,
        )],
        cas.as_ref(),
    )
    .unwrap();

    let (bytes, truncated, blobs_opened, _) =
        read_merkle_file_bytes(&cas, root, b"legacy_short.bin", logical_size as usize + 64)
            .unwrap()
            .expect("legacy_short.bin must exist");
    assert!(!truncated);
    assert_eq!(blobs_opened, 2, "must continue reading chunk 1 after short chunk 0");
    assert_eq!(bytes.len(), logical_size as usize);
    assert!(bytes[..100].iter().all(|&b| b == b'A'));
    assert!(
        bytes[100..cs].iter().all(|&b| b == 0),
        "short interior chunk tail [100..chunk_size) must be zero-padded"
    );
    assert_eq!(&bytes[cs..], marker, "chunk 1 must stay aligned at offset chunk_size");
}

#[test]
fn grep_byte_budget_skips_incomplete_prefix_to_prevent_anchor_false_positives() {
    let tmp = TempDir::new().unwrap();
    let src = tmp.path().join("src");
    fs::create_dir_all(&src).unwrap();
    fs::write(src.join("sample.txt"), b"foobar").unwrap();

    let cas = CasStore::open(CasConfig::new(tmp.path().join("cas")), Arc::new(NoopFetcher)).unwrap();
    let rep = ingest_dir(&cas, &src).unwrap();
    let (idx, _) =
        build_trigram_index(&cas, rep.root_shard_id, DEFAULT_MAX_INDEXED_FILE_BYTES).unwrap();

    let mount = MountInstance::new(
        MountConfig {
            mount_id: "budget-anchor".into(),
            root_shard_id: rep.root_shard_id,
            scratch_root: tmp.path().join("scratch"),
            read_only: false,
        },
        Arc::clone(&cas),
    )
    .unwrap();
    let cache = TrigramIndexCache::new();
    cache.insert_verified(rep.root_shard_id, Arc::new(idx));
    let engine = SearchEngine::new(cache);

    // File contains `foobar` (6 bytes). With `max_hydrate_bytes = 3`, only `foo` fits in budget;
    // regex `foo\z` MUST NOT falsely match at the artificial byte-budget cut!
    let mut opts = SearchOptions::default();
    opts.max_hydrate_bytes = 3;
    let res = engine.grep(&mount, r"foo\z", &opts).unwrap();
    assert!(
        res.matches.is_empty(),
        "truncated prefix must never produce false-positive end-of-file anchor matches"
    );
    assert!(res.stats.budget_exceeded);
    assert!(res.stats.truncated);

    // Same check against a live dirty inode (LiveInode candidate path).
    let (ino, _) = mount.lookup(ROOT_INO, b"sample.txt").unwrap();
    mount.write(ino, 0, b"foobaz").unwrap();
    let res_live = engine.grep(&mount, r"foo\z", &opts).unwrap();
    assert!(res_live.matches.is_empty());
    assert!(res_live.stats.budget_exceeded);
    assert!(res_live.stats.truncated);
}
