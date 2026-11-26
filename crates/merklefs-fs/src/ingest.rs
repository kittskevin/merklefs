//! Canonical local-directory ingester using frozen v1 encoding constants.
//!
//! - Regular files `<= INLINE_MAX_BYTES (4 KiB)` -> `ENTRY_FLAG_INLINE`
//! - Regular files `<= CHUNK_THRESHOLD_BYTES (16 MiB)` -> single CAS blob
//! - Regular files `> CHUNK_THRESHOLD_BYTES` -> `ExtentShard` of 4 MiB chunks (all-zero chunks encoded as `Hash256::ZERO` holes)
//! - Hardlinked regular files are flattened into independent entries sharing the same `content_id`
//! - Special nodes (FIFOs, sockets, device files) are skipped and counted in `IngestReport::skipped_special`

use std::fs::{self, File};
use std::io::Read;
use std::os::unix::ffi::OsStrExt;
use std::os::unix::fs::MetadataExt;
use std::path::Path;

use merklefs_cas::CasStore;
use merklefs_format::{
    build_prolly_dir, DirEntryInput, ExtentShardBuilder, Hash256, CHUNK_THRESHOLD_BYTES,
    DEFAULT_CHUNK_SIZE, INLINE_MAX_BYTES, MAX_NAMESPACE_DEPTH,
};

use crate::error::FsError;

#[derive(Debug, Clone, Default)]
pub struct IngestReport {
    pub root_shard_id: Hash256,
    pub dirs: usize,
    pub files_inline: usize,
    pub files_blob: usize,
    pub files_chunked: usize,
    pub symlinks: usize,
    pub skipped_special: usize,
    pub total_bytes: u64,
}

pub fn ingest_dir(cas: &CasStore, src_dir: &Path) -> Result<IngestReport, FsError> {
    // Follow top-level path (supports `/proc/self/fd/<dirfd>` from SCM_RIGHTS);
    // children inside `ingest_dir_rec` use `symlink_metadata` to preserve symlinks.
    let meta = fs::metadata(src_dir)?;
    if !meta.is_dir() {
        return Err(FsError::NotDir);
    }
    let mut report = IngestReport::default();
    let root_id = ingest_dir_rec(cas, src_dir, 0, &mut report)?;
    report.root_shard_id = root_id;
    Ok(report)
}

fn ingest_dir_rec(
    cas: &CasStore,
    dir: &Path,
    depth: usize,
    report: &mut IngestReport,
) -> Result<Hash256, FsError> {
    if depth > MAX_NAMESPACE_DEPTH {
        return Err(FsError::InvalidArg("directory nesting exceeds MAX_NAMESPACE_DEPTH"));
    }
    report.dirs += 1;

    let mut entries: Vec<DirEntryInput> = Vec::new();
    for item in fs::read_dir(dir)? {
        let item = item?;
        let name = item.file_name().as_bytes().to_vec();
        let path = item.path();
        let meta = fs::symlink_metadata(&path)?;
        let ft = meta.file_type();
        let mtime_ns = meta.mtime() * 1_000_000_000 + meta.mtime_nsec();
        let mode = meta.mode() & 0o7777;

        if ft.is_dir() {
            let child_id = ingest_dir_rec(cas, &path, depth + 1, report)?;
            entries.push(DirEntryInput::dir(name, mode, mtime_ns, child_id));
        } else if ft.is_symlink() {
            let target = fs::read_link(&path)?;
            let target_bytes = target.as_os_str().as_bytes().to_vec();
            if target_bytes.is_empty() || target_bytes.len() > INLINE_MAX_BYTES {
                report.skipped_special += 1;
                continue;
            }
            report.symlinks += 1;
            entries.push(DirEntryInput::symlink(name, mtime_ns, target_bytes));
        } else if ft.is_file() {
            let size = meta.len();
            report.total_bytes += size;
            if size <= INLINE_MAX_BYTES as u64 {
                let data = fs::read(&path)?;
                report.files_inline += 1;
                entries.push(DirEntryInput::file_inline(name, mode, mtime_ns, data));
            } else if size <= CHUNK_THRESHOLD_BYTES {
                let file = File::open(&path)?;
                let (content_id, actual_len) = cas.put_blob_from_file_local(&file)?;
                report.files_blob += 1;
                entries.push(DirEntryInput::file_blob(
                    name,
                    mode,
                    actual_len,
                    mtime_ns,
                    content_id,
                ));
            } else {
                let ext_id = ingest_chunked_file(cas, &path, size)?;
                report.files_chunked += 1;
                entries.push(DirEntryInput::file_chunked(
                    name, mode, size, mtime_ns, ext_id,
                ));
            }
        } else {
            report.skipped_special += 1;
        }
    }

    let shard_id = build_prolly_dir(&entries, cas)?;
    Ok(shard_id)
}

pub(crate) fn ingest_chunked_file(
    cas: &CasStore,
    path: &Path,
    file_size: u64,
) -> Result<Hash256, FsError> {
    let mut f = File::open(path)?;
    ingest_chunked_reader(cas, &mut f, file_size)
}

pub(crate) fn ingest_chunked_reader(
    cas: &CasStore,
    reader: &mut impl Read,
    file_size: u64,
) -> Result<Hash256, FsError> {
    let chunk_size = DEFAULT_CHUNK_SIZE as usize;
    let chunk_count = file_size.div_ceil(chunk_size as u64) as usize;
    let mut chunk_ids = Vec::with_capacity(chunk_count);
    let mut buf = vec![0u8; chunk_size];
    let mut remaining = file_size;

    while remaining > 0 {
        let want = (remaining as usize).min(chunk_size);
        let mut got = 0usize;
        while got < want {
            let n = reader.read(&mut buf[got..want])?;
            if n == 0 {
                break;
            }
            got += n;
        }
        let slice = &buf[..got];
        if slice.iter().all(|&b| b == 0) {
            chunk_ids.push(Hash256::ZERO);
        } else {
            let cid = cas.put_blob_bytes_local(slice)?;
            chunk_ids.push(cid);
        }
        remaining -= got as u64;
        if got < want {
            break;
        }
    }

    let (ext_id, ext_bytes) = ExtentShardBuilder::encode(file_size, DEFAULT_CHUNK_SIZE, &chunk_ids)?;
    cas.put_extent_shard_local(ext_bytes)?;
    Ok(ext_id)
}
