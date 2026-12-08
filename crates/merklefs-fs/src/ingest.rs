//! Canonical local-directory ingester using frozen v1 encoding constants.
//!
//! - Regular files `<= INLINE_MAX_BYTES (4 KiB)` -> `ENTRY_FLAG_INLINE`
//! - Regular files `<= CHUNK_THRESHOLD_BYTES (16 MiB)` -> single CAS blob
//! - Regular files `> CHUNK_THRESHOLD_BYTES` -> `ExtentShard` of 4 MiB chunks (all-zero chunks encoded as `Hash256::ZERO` holes)
//! - Hardlinked regular files are flattened into independent entries sharing the same `content_id`
//! - Special nodes (FIFOs, sockets, device files) are skipped and counted in `IngestReport::skipped_special`

use std::ffi::{CStr, CString};
use std::fs::File;
use std::io::{self, Read, Seek, SeekFrom};
use std::os::fd::{AsFd, AsRawFd, BorrowedFd, FromRawFd, IntoRawFd, OwnedFd};
use std::os::unix::ffi::OsStrExt;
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

struct DirGuard(*mut libc::DIR);

impl Drop for DirGuard {
    fn drop(&mut self) {
        if !self.0.is_null() {
            unsafe {
                libc::closedir(self.0);
            }
        }
    }
}

fn fstat_fd(fd: BorrowedFd<'_>) -> io::Result<libc::stat> {
    let mut st: libc::stat = unsafe { std::mem::zeroed() };
    let rc = unsafe { libc::fstat(fd.as_raw_fd(), &mut st) };
    if rc != 0 {
        return Err(io::Error::last_os_error());
    }
    Ok(st)
}

fn fstatat_nofollow(dir_fd: BorrowedFd<'_>, name: &CStr) -> io::Result<libc::stat> {
    let mut st: libc::stat = unsafe { std::mem::zeroed() };
    let rc = unsafe {
        libc::fstatat(
            dir_fd.as_raw_fd(),
            name.as_ptr(),
            &mut st,
            libc::AT_SYMLINK_NOFOLLOW,
        )
    };
    if rc != 0 {
        return Err(io::Error::last_os_error());
    }
    Ok(st)
}

fn openat_fd(dir_fd: BorrowedFd<'_>, name: &CStr, flags: libc::c_int) -> io::Result<OwnedFd> {
    let fd = unsafe { libc::openat(dir_fd.as_raw_fd(), name.as_ptr(), flags) };
    if fd < 0 {
        return Err(io::Error::last_os_error());
    }
    Ok(unsafe { OwnedFd::from_raw_fd(fd) })
}

fn readlinkat_bytes(dir_fd: BorrowedFd<'_>, name: &CStr) -> io::Result<Vec<u8>> {
    let mut buf = vec![0u8; INLINE_MAX_BYTES + 1];
    let n = unsafe {
        libc::readlinkat(
            dir_fd.as_raw_fd(),
            name.as_ptr(),
            buf.as_mut_ptr() as *mut libc::c_char,
            buf.len(),
        )
    };
    if n < 0 {
        return Err(io::Error::last_os_error());
    }
    buf.truncate(n as usize);
    Ok(buf)
}

#[inline]
fn stat_mtime_ns(st: &libc::stat) -> i64 {
    (st.st_mtime as i64)
        .saturating_mul(1_000_000_000)
        .saturating_add(st.st_mtime_nsec as i64)
}

pub fn ingest_dir(cas: &CasStore, src_dir: &Path) -> Result<IngestReport, FsError> {
    let cpath = CString::new(src_dir.as_os_str().as_bytes())
        .map_err(|_| FsError::InvalidArg("src_dir path contains NUL"))?;
    let fd = unsafe {
        libc::open(
            cpath.as_ptr(),
            libc::O_RDONLY | libc::O_DIRECTORY | libc::O_NOFOLLOW | libc::O_CLOEXEC,
        )
    };
    if fd < 0 {
        let err = io::Error::last_os_error();
        if err.raw_os_error() == Some(libc::ENOTDIR) {
            return Err(FsError::NotDir);
        }
        return Err(FsError::Io(err));
    }
    let dir_fd = unsafe { OwnedFd::from_raw_fd(fd) };
    ingest_dir_fd(cas, dir_fd.as_fd())
}

pub fn ingest_dir_fd(cas: &CasStore, dir_fd: BorrowedFd<'_>) -> Result<IngestReport, FsError> {
    let st = fstat_fd(dir_fd)?;
    if (st.st_mode & libc::S_IFMT) != libc::S_IFDIR {
        return Err(FsError::NotDir);
    }
    let mut report = IngestReport::default();
    let root_id = ingest_dir_fd_rec(cas, dir_fd, 0, &mut report)?;
    report.root_shard_id = root_id;
    Ok(report)
}

fn ingest_dir_fd_rec(
    cas: &CasStore,
    dir_fd: BorrowedFd<'_>,
    depth: usize,
    report: &mut IngestReport,
) -> Result<Hash256, FsError> {
    if depth > MAX_NAMESPACE_DEPTH {
        return Err(FsError::InvalidArg(
            "directory nesting exceeds MAX_NAMESPACE_DEPTH",
        ));
    }
    report.dirs += 1;

    let dot = CStr::from_bytes_with_nul(b".\0").unwrap();
    let scan_fd = openat_fd(
        dir_fd,
        dot,
        libc::O_RDONLY | libc::O_DIRECTORY | libc::O_CLOEXEC,
    )?;
    let scan_raw = scan_fd.into_raw_fd();
    let dir_ptr = unsafe { libc::fdopendir(scan_raw) };
    if dir_ptr.is_null() {
        let err = io::Error::last_os_error();
        unsafe {
            libc::close(scan_raw);
        }
        return Err(FsError::Io(err));
    }
    let dir_guard = DirGuard(dir_ptr);

    let mut entries: Vec<DirEntryInput> = Vec::new();
    loop {
        unsafe {
            *libc::__errno_location() = 0;
        }
        let ent = unsafe { libc::readdir(dir_guard.0) };
        if ent.is_null() {
            let errno = unsafe { *libc::__errno_location() };
            if errno != 0 {
                return Err(FsError::Io(io::Error::from_raw_os_error(errno)));
            }
            break;
        }
        let name_cstr = unsafe { CStr::from_ptr((*ent).d_name.as_ptr()) };
        let name_bytes = name_cstr.to_bytes();
        if name_bytes == b"." || name_bytes == b".." {
            continue;
        }

        let st = fstatat_nofollow(dir_fd, name_cstr)?;
        match st.st_mode & libc::S_IFMT {
            libc::S_IFDIR => {
                let child_fd = openat_fd(
                    dir_fd,
                    name_cstr,
                    libc::O_RDONLY | libc::O_DIRECTORY | libc::O_NOFOLLOW | libc::O_CLOEXEC,
                )?;
                let child_st = fstat_fd(child_fd.as_fd())?;
                if (child_st.st_mode & libc::S_IFMT) != libc::S_IFDIR {
                    return Err(FsError::NotDir);
                }
                let mtime_ns = stat_mtime_ns(&child_st);
                let mode = (child_st.st_mode as u32) & 0o7777;
                let child_id = ingest_dir_fd_rec(cas, child_fd.as_fd(), depth + 1, report)?;
                entries.push(DirEntryInput::dir(
                    name_bytes.to_vec(),
                    mode,
                    mtime_ns,
                    child_id,
                ));
            }
            libc::S_IFLNK => {
                let target_bytes = readlinkat_bytes(dir_fd, name_cstr)?;
                if target_bytes.is_empty() || target_bytes.len() > INLINE_MAX_BYTES {
                    report.skipped_special += 1;
                    continue;
                }
                let mtime_ns = stat_mtime_ns(&st);
                report.symlinks += 1;
                entries.push(DirEntryInput::symlink(
                    name_bytes.to_vec(),
                    mtime_ns,
                    target_bytes,
                ));
            }
            libc::S_IFREG => {
                let file_fd = openat_fd(
                    dir_fd,
                    name_cstr,
                    libc::O_RDONLY | libc::O_NOFOLLOW | libc::O_CLOEXEC | libc::O_NONBLOCK,
                )?;
                let file_st = fstat_fd(file_fd.as_fd())?;
                if (file_st.st_mode & libc::S_IFMT) != libc::S_IFREG {
                    report.skipped_special += 1;
                    continue;
                }
                let mut file = File::from(file_fd);
                let size = u64::try_from(file_st.st_size).unwrap_or(0);
                let mtime_ns = stat_mtime_ns(&file_st);
                let mode = (file_st.st_mode as u32) & 0o7777;

                if size <= INLINE_MAX_BYTES as u64 {
                    let mut data = Vec::with_capacity(size as usize);
                    file.by_ref()
                        .take((INLINE_MAX_BYTES + 1) as u64)
                        .read_to_end(&mut data)?;
                    if data.len() <= INLINE_MAX_BYTES {
                        report.total_bytes += data.len() as u64;
                        report.files_inline += 1;
                        entries.push(DirEntryInput::file_inline(
                            name_bytes.to_vec(),
                            mode,
                            mtime_ns,
                            data,
                        ));
                    } else {
                        file.seek(SeekFrom::Start(0))?;
                        let (content_id, actual_len) = cas.put_blob_from_file_local(&file)?;
                        report.total_bytes += actual_len;
                        report.files_blob += 1;
                        entries.push(DirEntryInput::file_blob(
                            name_bytes.to_vec(),
                            mode,
                            actual_len,
                            mtime_ns,
                            content_id,
                        ));
                    }
                } else if size <= CHUNK_THRESHOLD_BYTES {
                    let (content_id, actual_len) = cas.put_blob_from_file_local(&file)?;
                    report.total_bytes += actual_len;
                    report.files_blob += 1;
                    entries.push(DirEntryInput::file_blob(
                        name_bytes.to_vec(),
                        mode,
                        actual_len,
                        mtime_ns,
                        content_id,
                    ));
                } else {
                    let ext_id = ingest_chunked_reader(cas, &mut file, size)?;
                    report.total_bytes += size;
                    report.files_chunked += 1;
                    entries.push(DirEntryInput::file_chunked(
                        name_bytes.to_vec(),
                        mode,
                        size,
                        mtime_ns,
                        ext_id,
                    ));
                }
            }
            _ => {
                report.skipped_special += 1;
            }
        }
    }

    let shard_id = build_prolly_dir(&entries, cas)?;
    Ok(shard_id)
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
