//! Comprehensive Track 3 (`merklefs-git`) test suite:
//! 1. Bare packfile repo byte-for-byte differential verification vs `git ls-tree` + `git cat-file`
//!    (100644, 100755, 120000, 160000 EmptyDir/Skip/Error, inline/blob/>16MiB sparse chunked,
//!     foo/ vs foo-bar sort order, annotated/lightweight tags, HEAD~1, raw tree OID)
//! 2. Incremental commit O(changed) subtree/blob reuse + fresh-CasStore restart GC eviction resilience
//! 3. Security hardening: alternates, .git symlinks, gitdir:, config [include]/sha256,
//!    SHA-1 bitflip integrity failure, .git/NTFS/HFS aliases, SafeRelative symlinks,
//!    depth > 64, and exponential DAG tree-bomb expanded-file limit enforcement

use std::collections::BTreeMap;
use std::fs;
use std::os::unix::fs::symlink;
use std::path::Path;
use std::process::Command;
use std::sync::Arc;

use merklefs_cas::{CasConfig, CasStore, NoopFetcher};
use merklefs_format::{
    EntryKind, Hash256, ProllyCursor, ENTRY_FLAG_CHUNKED, ENTRY_FLAG_INLINE, MAX_NAMESPACE_DEPTH,
};
use merklefs_git::{
    ingest_git_rev, is_forbidden_dot_git, GitIngestError, GitIngestOptions, SubmoduleMode,
    SymlinkPolicy,
};
use merklefs_index::{read_tree_entry_bytes, TreeFileEntry};
use tempfile::TempDir;

fn git(dir: &Path, args: &[&str]) -> String {
    let out = Command::new("git")
        .current_dir(dir)
        .env("GIT_AUTHOR_NAME", "Tester")
        .env("GIT_AUTHOR_EMAIL", "test@example.com")
        .env("GIT_COMMITTER_NAME", "Tester")
        .env("GIT_COMMITTER_EMAIL", "test@example.com")
        .args(args)
        .output()
        .expect("run git");
    assert!(
        out.status.success(),
        "git {:?} failed: stdout={} stderr={}",
        args,
        String::from_utf8_lossy(&out.stdout),
        String::from_utf8_lossy(&out.stderr)
    );
    String::from_utf8_lossy(&out.stdout).trim().to_string()
}

fn git_raw(dir: &Path, args: &[&str]) -> Vec<u8> {
    let out = Command::new("git")
        .current_dir(dir)
        .args(args)
        .output()
        .expect("run git");
    assert!(
        out.status.success(),
        "git {:?} failed: stderr={}",
        args,
        String::from_utf8_lossy(&out.stderr)
    );
    out.stdout
}

#[derive(Debug, PartialEq, Eq)]
enum FlatEntry {
    File { mode: u32, bytes: Vec<u8> },
    Symlink { target: Vec<u8> },
    EmptyDir,
}

fn walk_merkle_tree_full(
    cas: &CasStore,
    dir_shard_id: Hash256,
    prefix: &[u8],
    out: &mut BTreeMap<Vec<u8>, FlatEntry>,
) {
    let mut cursor = ProllyCursor::new(dir_shard_id, cas).unwrap();
    let mut count = 0usize;
    while let Some((leaf, idx)) = cursor.next_entry(cas).unwrap() {
        let e = leaf.entry(idx);
        count += 1;
        let mut rel = Vec::new();
        if !prefix.is_empty() {
            rel.extend_from_slice(prefix);
            rel.push(b'/');
        }
        rel.extend_from_slice(e.name);
        match e.kind {
            EntryKind::Dir => {
                let before = out.len();
                walk_merkle_tree_full(cas, e.target_id, &rel, out);
                if out.len() == before {
                    out.insert(rel, FlatEntry::EmptyDir);
                }
            }
            EntryKind::File => {
                let tfe = TreeFileEntry {
                    rel_path: rel.clone(),
                    target_id: e.target_id,
                    size: e.size,
                    entry_flags: e.flags,
                    inline_data: if (e.flags & ENTRY_FLAG_INLINE) != 0 {
                        Some(e.inline_data.unwrap_or(&[]).to_vec())
                    } else {
                        None
                    },
                };
                let (bytes, trunc, _, _) = read_tree_entry_bytes(cas, &tfe, 64 * 1024 * 1024).unwrap();
                assert!(!trunc);
                out.insert(
                    rel,
                    FlatEntry::File {
                        mode: e.mode,
                        bytes,
                    },
                );
            }
            EntryKind::Symlink => {
                out.insert(
                    rel,
                    FlatEntry::Symlink {
                        target: e.inline_data.unwrap_or(&[]).to_vec(),
                    },
                );
            }
            EntryKind::RadixChild => {}
        }
    }
    let _ = count;
}

/// Build ground truth directly from `git ls-tree -r -z --full-tree <rev>` + `git cat-file`.
fn git_oracle_tree(repo_dir: &Path, rev: &str, submodule_mode: SubmoduleMode) -> BTreeMap<Vec<u8>, FlatEntry> {
    let listing = git_raw(repo_dir, &["ls-tree", "-r", "-z", "--full-tree", rev]);
    let mut out = BTreeMap::new();
    for rec in listing.split(|&b| b == 0).filter(|r| !r.is_empty()) {
        let tab = rec.iter().position(|&b| b == b'\t').unwrap();
        let meta = std::str::from_utf8(&rec[..tab]).unwrap();
        let path = rec[tab + 1..].to_vec();
        let parts: Vec<&str> = meta.split_whitespace().collect();
        let mode_str = parts[0];
        let kind = parts[1];
        let oid = parts[2];
        match (mode_str, kind) {
            ("100644", "blob") | ("100755", "blob") => {
                let mode = if mode_str == "100755" { 0o755 } else { 0o644 };
                let bytes = git_raw(repo_dir, &["cat-file", "blob", oid]);
                out.insert(path, FlatEntry::File { mode, bytes });
            }
            ("120000", "blob") => {
                let target = git_raw(repo_dir, &["cat-file", "blob", oid]);
                out.insert(path, FlatEntry::Symlink { target });
            }
            ("160000", "commit") => {
                if submodule_mode == SubmoduleMode::EmptyDir {
                    out.insert(path, FlatEntry::EmptyDir);
                }
            }
            _ => {}
        }
    }
    out
}

#[test]
fn bare_packed_repo_differential_vs_git_ls_tree_and_cat_file() {
    let tmp = TempDir::new().unwrap();
    let work = tmp.path().join("work");
    fs::create_dir_all(&work).unwrap();
    git(&work, &["init", "-b", "main"]);

    // Commit 1: base files + tricky Git-vs-raw sort order (`foo/` dir vs `foo-bar` file!)
    fs::create_dir_all(work.join("foo")).unwrap();
    fs::write(work.join("foo/inside.txt"), b"inside foo dir\n").unwrap();
    fs::write(work.join("foo-bar"), b"hyphenated file sorting before foo/ in git!\n").unwrap();
    fs::write(work.join("run.sh"), b"#!/bin/sh\necho hi\n").unwrap();
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        fs::set_permissions(work.join("run.sh"), fs::Permissions::from_mode(0o755)).unwrap();
    }
    symlink("foo/inside.txt", work.join("link_rel")).unwrap();
    git(&work, &["add", "-A"]);
    git(&work, &["commit", "-m", "c1"]);
    git(&work, &["tag", "v0.1"]);

    // Commit 2: add >4KiB blob, >16MiB chunked file with a 4MiB all-zero sparse hole, AND a gitlink (160000)!
    let big_blob = vec![b'B'; 12 * 1024];
    fs::write(work.join("blob.dat"), &big_blob).unwrap();

    let mut chunked = vec![b'A'; 4 * 1024 * 1024]; // chunk 0: 'A'
    chunked.extend(vec![0u8; 4 * 1024 * 1024]); // chunk 1: all-zero sparse hole!
    chunked.extend(vec![b'C'; 9 * 1024 * 1024]); // chunks 2..4: 'C' (total 17 MiB > 16 MiB)
    fs::write(work.join("huge_sparse.bin"), &chunked).unwrap();

    git(&work, &["add", "-A"]);
    // Inject a 160000 gitlink into index cleanly without cloning a real submodule!
    let c1_oid = git(&work, &["rev-parse", "HEAD"]);
    git(
        &work,
        &[
            "update-index",
            "--add",
            "--cacheinfo",
            &format!("160000,{c1_oid},submod"),
        ],
    );
    git(&work, &["commit", "-m", "c2"]);
    git(&work, &["tag", "-a", "v0.2", "-m", "annotated release tag"]);
    git(&work, &["gc", "--aggressive", "--prune=now"]);

    // Clone into a pure BARE packed repo (ZERO working tree!)
    let bare = tmp.path().join("repo.git");
    git(tmp.path(), &["clone", "--bare", work.to_str().unwrap(), bare.to_str().unwrap()]);
    git(&bare, &["gc", "--aggressive", "--prune=now"]);

    let cas = CasStore::open(CasConfig::new(tmp.path().join("cas")), Arc::new(NoopFetcher)).unwrap();

    // 1. Ingest annotated tag `v0.2` (with SubmoduleMode::EmptyDir + --index)
    let mut opts = GitIngestOptions::default();
    opts.build_index = true;
    let rep = ingest_git_rev(&cas, &bare, "v0.2", &opts).unwrap();
    assert_eq!(rep.files_chunked, 1);
    assert_eq!(rep.symlinks, 1);
    assert_eq!(rep.submodules, 1);
    assert!(rep.index.is_some());

    let root_id = Hash256::from_hex(&rep.root_shard_id).unwrap();
    let mut actual = BTreeMap::new();
    walk_merkle_tree_full(&cas, root_id, &[], &mut actual);
    let expected = git_oracle_tree(&bare, "v0.2", SubmoduleMode::EmptyDir);
    assert_eq!(actual, expected, "merklefs tree MUST match git ls-tree + cat-file byte-for-byte!");

    // Confirm chunk 1 of huge_sparse.bin was encoded as Hash256::ZERO sparse hole!
    let (leaf, idx) = merklefs_format::lookup_prolly_dir(root_id, b"huge_sparse.bin", cas.as_ref())
        .unwrap()
        .unwrap();
    let he = leaf.entry(idx);
    assert_ne!(he.flags & ENTRY_FLAG_CHUNKED, 0);
    let ext = cas.ensure_extent_shard(he.target_id, Some(he.size)).unwrap();
    assert!(ext.chunk_id(1).is_zero(), "4 MiB all-zero chunk MUST be sparse Hash256::ZERO");

    // 2. Verify HEAD~1, lightweight tag v0.1, raw tree OID all resolve to exact same root_shard_id!
    let r_parent = ingest_git_rev(&cas, &bare, "HEAD~1", &GitIngestOptions::default()).unwrap();
    let r_tag = ingest_git_rev(&cas, &bare, "v0.1", &GitIngestOptions::default()).unwrap();
    let raw_tree = git(&bare, &["rev-parse", "v0.1^{tree}"]);
    let r_tree = ingest_git_rev(&cas, &bare, &raw_tree, &GitIngestOptions::default()).unwrap();
    assert_eq!(r_parent.root_shard_id, r_tag.root_shard_id);
    assert_eq!(r_parent.root_shard_id, r_tree.root_shard_id);

    // 3. Verify SubmoduleMode::Skip and SubmoduleMode::Error
    let mut skip_opts = GitIngestOptions::default();
    skip_opts.submodule_mode = SubmoduleMode::Skip;
    let r_skip = ingest_git_rev(&cas, &bare, "HEAD", &skip_opts).unwrap();
    let mut actual_skip = BTreeMap::new();
    walk_merkle_tree_full(
        &cas,
        Hash256::from_hex(&r_skip.root_shard_id).unwrap(),
        &[],
        &mut actual_skip,
    );
    assert_eq!(actual_skip, git_oracle_tree(&bare, "HEAD", SubmoduleMode::Skip));
    assert!(!actual_skip.contains_key(b"submod".as_slice()));

    let mut err_opts = GitIngestOptions::default();
    err_opts.submodule_mode = SubmoduleMode::Error;
    assert!(matches!(
        ingest_git_rev(&cas, &bare, "HEAD", &err_opts),
        Err(GitIngestError::SubmoduleRejected)
    ));
}

#[test]
fn incremental_commit_cache_reuse_and_restart_gc_eviction_resilience() {
    let tmp = TempDir::new().unwrap();
    let work = tmp.path().join("work");
    fs::create_dir_all(&work).unwrap();
    git(&work, &["init", "-b", "main"]);

    // 20 dirs x 20 files (mix of inline + >4KiB blobs) = 400 files
    let blob_pad = vec![b'X'; 5000];
    for d in 0..20 {
        let dd = work.join(format!("dir_{d:02}"));
        fs::create_dir_all(&dd).unwrap();
        for f in 0..20 {
            let mut body = if f < 5 { blob_pad.clone() } else { Vec::new() };
            body.extend_from_slice(format!("file {d}/{f}\n").as_bytes());
            fs::write(dd.join(format!("f_{f:02}.txt")), &body).unwrap();
        }
    }
    git(&work, &["add", "-A"]);
    git(&work, &["commit", "-m", "c1"]);

    // Commit 2: modify only 2 files in dir_00 (19 other subtrees completely unchanged!)
    fs::write(work.join("dir_00/f_00.txt"), b"updated file 0\n").unwrap();
    fs::write(work.join("dir_00/f_01.txt"), b"updated file 1\n").unwrap();
    git(&work, &["add", "-A"]);
    git(&work, &["commit", "-m", "c2"]);

    let cas_dir = tmp.path().join("cas");
    let cas = CasStore::open(CasConfig::new(&cas_dir), Arc::new(NoopFetcher)).unwrap();

    // 1. Ingest C1, then C2 into same CAS -> must reuse 19 unchanged subtrees + unchanged blobs in dir_00!
    let r1 = ingest_git_rev(&cas, &work, "HEAD~1", &GitIngestOptions::default()).unwrap();
    assert_eq!(r1.dirs_reused, 0);
    assert_eq!(r1.expanded_files, 400);

    let r2 = ingest_git_rev(&cas, &work, "HEAD", &GitIngestOptions::default()).unwrap();
    assert_eq!(r2.dirs_reused, 19, "19 unchanged subtrees MUST hit git-map cache!");
    assert!(r2.blobs_reused >= 3, "unchanged >4KiB blobs in dir_00 MUST hit blob cache!");

    // Confirm C2's root_shard_id equals a fresh cold ingest into a brand-new empty CAS!
    let cold_cas = CasStore::open(CasConfig::new(tmp.path().join("cold_cas")), Arc::new(NoopFetcher)).unwrap();
    let r2_cold = ingest_git_rev(&cold_cas, &work, "HEAD", &GitIngestOptions::default()).unwrap();
    assert_eq!(r2.root_shard_id, r2_cold.root_shard_id);

    // 2. Restart resilience + real GC eviction: open a FRESH CasStore (empty local_only & complete_meta),
    //    run gc_sweep(&[]) -> MUST actually evict unpinned objects + git-map entries -> re-ingest cleanly!
    drop(cas);
    let restarted_cas = CasStore::open(CasConfig::new(&cas_dir), Arc::new(NoopFetcher)).unwrap();
    let gc = restarted_cas.gc_sweep(&[]).unwrap();
    assert!(
        gc.evicted_objects > 50,
        "fresh CasStore gc_sweep(&[]) MUST actually evict unpinned shards/blobs/git-map (evicted={})",
        gc.evicted_objects
    );

    let r2_after_gc =
        ingest_git_rev(&restarted_cas, &work, "HEAD", &GitIngestOptions::default()).unwrap();
    assert_eq!(r2_after_gc.root_shard_id, r2_cold.root_shard_id);
    let root_id = Hash256::from_hex(&r2_after_gc.root_shard_id).unwrap();
    restarted_cas.ensure_dir_shard(root_id).unwrap();
}

#[test]
fn security_confinement_sha1_integrity_dot_git_symlinks_and_dag_bomb() {
    // 1. Unit-check `.git` / NTFS / HFS alias rejection
    for bad in [
        b".git".as_slice(),
        b".GIT",
        b".git.",
        b".git ",
        b"git~1",
        b"GIT~99",
        b".git::$INDEX_ALLOCATION",
        ".g\u{200c}it".as_bytes(),
        ".gi\u{feff}t".as_bytes(),
    ] {
        assert!(is_forbidden_dot_git(bad), "MUST reject {:?}", String::from_utf8_lossy(bad));
    }
    assert!(!is_forbidden_dot_git(b".gitignore"));
    assert!(!is_forbidden_dot_git(b".github"));
    assert!(!is_forbidden_dot_git(b"git_utils.rs"));

    let tmp = TempDir::new().unwrap();
    let cas = CasStore::open(CasConfig::new(tmp.path().join("cas")), Arc::new(NoopFetcher)).unwrap();

    // Helper to build a minimal valid repo
    let make_repo = |name: &str| {
        let p = tmp.path().join(name);
        fs::create_dir_all(&p).unwrap();
        git(&p, &["init", "-b", "main"]);
        fs::write(p.join("ok.txt"), b"hello\n").unwrap();
        git(&p, &["add", "-A"]);
        git(&p, &["commit", "-m", "init"]);
        p
    };

    // 2. Reject objects/info/alternates
    let r_alt = make_repo("r_alt");
    fs::create_dir_all(r_alt.join(".git/objects/info")).unwrap();
    fs::write(r_alt.join(".git/objects/info/alternates"), "/etc\n").unwrap();
    assert!(matches!(
        ingest_git_rev(&cas, &r_alt, "HEAD", &GitIngestOptions::default()),
        Err(GitIngestError::UnsafeGitDir(_))
    ));

    // 3. Reject symlink inside .git/
    let r_sym = make_repo("r_sym");
    symlink("/etc/passwd", r_sym.join(".git/refs/heads/evil")).unwrap();
    assert!(matches!(
        ingest_git_rev(&cas, &r_sym, "HEAD", &GitIngestOptions::default()),
        Err(GitIngestError::UnsafeGitDir(_))
    ));

    // 4. Reject `gitdir:` file indirection
    let r_gd = tmp.path().join("r_gitdir");
    fs::create_dir_all(&r_gd).unwrap();
    fs::write(r_gd.join(".git"), "gitdir: /tmp/somewhere\n").unwrap();
    assert!(matches!(
        ingest_git_rev(&cas, &r_gd, "HEAD", &GitIngestOptions::default()),
        Err(GitIngestError::UnsafeGitDir(_))
    ));

    // 5. Reject config `[include]` and `extensions.objectFormat = sha256`
    let r_inc = make_repo("r_inc");
    let mut cfg = fs::read_to_string(r_inc.join(".git/config")).unwrap();
    cfg.push_str("\n[include]\n\tpath = /etc/passwd\n");
    fs::write(r_inc.join(".git/config"), cfg).unwrap();
    assert!(matches!(
        ingest_git_rev(&cas, &r_inc, "HEAD", &GitIngestOptions::default()),
        Err(GitIngestError::UnsupportedRepoConfig(_))
    ));

    let r_256 = make_repo("r_256");
    let mut cfg2 = fs::read_to_string(r_256.join(".git/config")).unwrap();
    cfg2.push_str("\n[extensions]\n\tobjectFormat = sha256\n");
    fs::write(r_256.join(".git/config"), cfg2).unwrap();
    assert!(matches!(
        ingest_git_rev(&cas, &r_256, "HEAD", &GitIngestOptions::default()),
        Err(GitIngestError::UnsupportedRepoConfig(_))
    ));

    // 6. Reject SHA-1 corrupt/lying loose object!
    let r_corrupt = make_repo("r_corrupt");
    let blob_oid = git(&r_corrupt, &["rev-parse", "HEAD:ok.txt"]);
    let loose_path = r_corrupt
        .join(".git/objects")
        .join(&blob_oid[0..2])
        .join(&blob_oid[2..]);
    // Replace loose object with a valid zlib-compressed Git blob of DIFFERENT bytes!
    let other_oid = git(&r_corrupt, &["hash-object", "-w", "--stdin"]); // empty blob!
    let other_path = r_corrupt
        .join(".git/objects")
        .join(&other_oid[0..2])
        .join(&other_oid[2..]);
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        fs::set_permissions(&loose_path, fs::Permissions::from_mode(0o644)).unwrap();
    }
    fs::copy(&other_path, &loose_path).unwrap();
    assert!(matches!(
        ingest_git_rev(&cas, &r_corrupt, "HEAD", &GitIngestOptions::default()),
        Err(GitIngestError::ObjectIntegrityFailure(_))
    ));

    // 7. Reject absolute / `..` symlinks under SymlinkPolicy::SafeRelative
    let r_sl = make_repo("r_sl");
    symlink("/etc/passwd", r_sl.join("abs_link")).unwrap();
    git(&r_sl, &["add", "-A"]);
    git(&r_sl, &["commit", "-m", "abs symlink"]);
    let mut safe_opts = GitIngestOptions::default();
    safe_opts.symlink_policy = SymlinkPolicy::SafeRelative;
    assert!(matches!(
        ingest_git_rev(&cas, &r_sl, "HEAD", &safe_opts),
        Err(GitIngestError::InvalidSymlink(_))
    ));

    // 8. Reject depth > MAX_NAMESPACE_DEPTH (64)
    let r_deep = make_repo("r_deep");
    let mut cur_path = r_deep.clone();
    for i in 0..=(MAX_NAMESPACE_DEPTH + 2) {
        cur_path = cur_path.join(format!("d{i}"));
    }
    fs::create_dir_all(&cur_path).unwrap();
    fs::write(cur_path.join("leaf.txt"), b"too deep\n").unwrap();
    git(&r_deep, &["add", "-A"]);
    git(&r_deep, &["commit", "-m", "too deep"]);
    assert!(matches!(
        ingest_git_rev(&cas, &r_deep, "HEAD", &GitIngestOptions::default()),
        Err(GitIngestError::DepthExceeded(_))
    ));

    // 9. Exponential DAG tree-bomb: 10 levels x 4 identical child refs = 4^10 = 1,048,576 files
    //    from only 11 Git tree objects! MUST fail with LimitExceeded(max_total_files)!
    let r_bomb = make_repo("r_bomb");
    let leaf_blob = git(&r_bomb, &["rev-parse", "HEAD:ok.txt"]);
    let mut tree_oid = {
        let mut child = Command::new("git")
            .current_dir(&r_bomb)
            .args(["mktree"])
            .stdin(std::process::Stdio::piped())
            .stdout(std::process::Stdio::piped())
            .spawn()
            .unwrap();
        use std::io::Write;
        writeln!(child.stdin.as_mut().unwrap(), "100644 blob {leaf_blob}\tf").unwrap();
        let out = child.wait_with_output().unwrap();
        String::from_utf8(out.stdout).unwrap().trim().to_string()
    };
    for _ in 0..10 {
        let mut child = Command::new("git")
            .current_dir(&r_bomb)
            .args(["mktree"])
            .stdin(std::process::Stdio::piped())
            .stdout(std::process::Stdio::piped())
            .spawn()
            .unwrap();
        use std::io::Write;
        for c in ["a", "b", "c", "d"] {
            writeln!(child.stdin.as_mut().unwrap(), "040000 tree {tree_oid}\t{c}").unwrap();
        }
        let out = child.wait_with_output().unwrap();
        tree_oid = String::from_utf8(out.stdout).unwrap().trim().to_string();
    }
    let mut bomb_opts = GitIngestOptions::default();
    bomb_opts.max_total_files = 10_000;
    assert!(matches!(
        ingest_git_rev(&cas, &r_bomb, &tree_oid, &bomb_opts),
        Err(GitIngestError::LimitExceeded(_))
    ));
}

#[test]
fn openat_nofollow_rejects_symlinked_git_metadata() {
    let tmp = TempDir::new().unwrap();
    let cas = CasStore::open(CasConfig::new(tmp.path().join("cas")), Arc::new(NoopFetcher)).unwrap();

    let make_repo = |name: &str| {
        let p = tmp.path().join(name);
        fs::create_dir_all(&p).unwrap();
        git(&p, &["init", "-b", "main"]);
        fs::write(p.join("ok.txt"), b"hello\n").unwrap();
        git(&p, &["add", "-A"]);
        git(&p, &["commit", "-m", "init"]);
        p
    };

    // 1. Symlinked HEAD
    let r_head = make_repo("sym_head");
    let ext_head = tmp.path().join("ext_HEAD");
    fs::write(&ext_head, "ref: refs/heads/main\n").unwrap();
    fs::remove_file(r_head.join(".git/HEAD")).unwrap();
    symlink(&ext_head, r_head.join(".git/HEAD")).unwrap();
    assert!(matches!(
        ingest_git_rev(&cas, &r_head, "HEAD", &GitIngestOptions::default()),
        Err(GitIngestError::UnsafeGitDir(_))
    ));

    // 2. Symlinked config
    let r_cfg = make_repo("sym_config");
    let ext_cfg = tmp.path().join("ext_config");
    fs::copy(r_cfg.join(".git/config"), &ext_cfg).unwrap();
    fs::remove_file(r_cfg.join(".git/config")).unwrap();
    symlink(&ext_cfg, r_cfg.join(".git/config")).unwrap();
    assert!(matches!(
        ingest_git_rev(&cas, &r_cfg, "HEAD", &GitIngestOptions::default()),
        Err(GitIngestError::UnsafeGitDir(_))
    ));

    // 3. Symlinked packed-refs
    let r_packed = make_repo("sym_packed_refs");
    git(&r_packed, &["pack-refs", "--all"]);
    let ext_packed = tmp.path().join("ext_packed_refs");
    fs::copy(r_packed.join(".git/packed-refs"), &ext_packed).unwrap();
    fs::remove_file(r_packed.join(".git/packed-refs")).unwrap();
    symlink(&ext_packed, r_packed.join(".git/packed-refs")).unwrap();
    assert!(matches!(
        ingest_git_rev(&cas, &r_packed, "HEAD", &GitIngestOptions::default()),
        Err(GitIngestError::UnsafeGitDir(_))
    ));

    // 4. Symlinked loose ref (refs/heads/main)
    let r_loose = make_repo("sym_loose_ref");
    let ext_ref = tmp.path().join("ext_main_ref");
    fs::copy(r_loose.join(".git/refs/heads/main"), &ext_ref).unwrap();
    fs::remove_file(r_loose.join(".git/refs/heads/main")).unwrap();
    symlink(&ext_ref, r_loose.join(".git/refs/heads/main")).unwrap();
    assert!(matches!(
        ingest_git_rev(&cas, &r_loose, "HEAD", &GitIngestOptions::default()),
        Err(GitIngestError::UnsafeGitDir(_))
    ));

    // 5. Symlinked objects/info/alternates
    let r_alt = make_repo("sym_alternates");
    fs::create_dir_all(r_alt.join(".git/objects/info")).unwrap();
    let ext_alt = tmp.path().join("ext_alt");
    fs::write(&ext_alt, "").unwrap();
    symlink(&ext_alt, r_alt.join(".git/objects/info/alternates")).unwrap();
    assert!(matches!(
        ingest_git_rev(&cas, &r_alt, "HEAD", &GitIngestOptions::default()),
        Err(GitIngestError::UnsafeGitDir(_))
    ));
}

#[test]
fn git_map_cache_enforces_stricter_policy_limits_on_warm_hit() {
    let tmp = TempDir::new().unwrap();
    let work = tmp.path().join("work");
    fs::create_dir_all(work.join("sub")).unwrap();
    git(&work, &["init", "-b", "main"]);

    // Subtree with 5 entries including a 12 KiB blob.
    for i in 0..4 {
        fs::write(work.join(format!("sub/f_{i}.txt")), format!("file {i}\n")).unwrap();
    }
    fs::write(work.join("sub/big.bin"), vec![b'Z'; 12 * 1024]).unwrap();
    git(&work, &["add", "-A"]);
    git(&work, &["commit", "-m", "init"]);

    let cas = CasStore::open(CasConfig::new(tmp.path().join("cas")), Arc::new(NoopFetcher)).unwrap();

    // 1. Warm the git-map/v1 cache with generous limits.
    let generous = GitIngestOptions::default();
    let r1 = ingest_git_rev(&cas, &work, "HEAD", &generous).unwrap();
    assert_eq!(r1.dirs_reused, 0);

    // 2. Re-ingest with stricter max_dir_entries (2 < 5) -> MUST fail LimitExceeded!
    let mut strict_entries = GitIngestOptions::default();
    strict_entries.max_dir_entries = 2;
    assert!(matches!(
        ingest_git_rev(&cas, &work, "HEAD", &strict_entries),
        Err(GitIngestError::LimitExceeded(_))
    ));

    // 3. Re-ingest with stricter max_blob_bytes (4096 < 12288) -> MUST fail LimitExceeded!
    let mut strict_blob = GitIngestOptions::default();
    strict_blob.max_blob_bytes = 4096;
    assert!(matches!(
        ingest_git_rev(&cas, &work, "HEAD", &strict_blob),
        Err(GitIngestError::LimitExceeded(_))
    ));

    // 4. Re-ingest with stricter max_tree_bytes (16) -> MUST fail LimitExceeded!
    let mut strict_tree = GitIngestOptions::default();
    strict_tree.max_tree_bytes = 16;
    assert!(matches!(
        ingest_git_rev(&cas, &work, "HEAD", &strict_tree),
        Err(GitIngestError::LimitExceeded(_))
    ));

    // 5. Re-ingest with tighter-but-sufficient limits -> MUST still reuse warm cache!
    let mut fits = GitIngestOptions::default();
    fits.max_dir_entries = 10;
    fits.max_blob_bytes = 32 * 1024;
    let r2 = ingest_git_rev(&cas, &work, "HEAD", &fits).unwrap();
    assert_eq!(r2.root_shard_id, r1.root_shard_id);
    assert!(r2.dirs_reused >= 1, "expected warm cache reuse when within stricter limits");
}
