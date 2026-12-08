//! Shared local NVMe Content-Addressed Store (`CasStore`) with crash-safe publication,
//! pinned `CasFd` leases, detached single-flight faulting, GC, and background prehydration.

use std::collections::{HashMap, HashSet};
use std::ffi::CString;
use std::fs::{self, File, OpenOptions};
use std::io::{self, Read, Write};
use std::os::unix::ffi::OsStrExt;
use std::os::unix::fs::PermissionsExt;
use std::os::unix::io::AsRawFd;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{mpsc, Arc};
use std::thread;
use std::time::Duration;

use merklefs_format::{
    Domain, DomainHasher, EntryKind, FormatError, Hash256, ProllyCursor, ShardLoader, ShardSink,
    ValidatedExtent, ValidatedShard, ENTRY_FLAG_CHUNKED, ENTRY_FLAG_INLINE, MAX_NAMESPACE_DEPTH,
    MAX_ROUTING_DEPTH,
};
use parking_lot::{Mutex, RwLock};

use crate::cache::{CacheStats, ShardCache};
use crate::error::CasError;
use crate::singleflight::SingleFlight;

/// Typed metadata kinds for the transport-neutral `ObjectFetcher` seam.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum MetaKind {
    DirShard,
    ExtentShard,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum ObjectKind {
    DirShard,
    ExtentShard,
    Blob,
}

impl ObjectKind {
    fn domain(self) -> Domain {
        match self {
            ObjectKind::DirShard => Domain::DirShard,
            ObjectKind::ExtentShard => Domain::ExtentShard,
            ObjectKind::Blob => Domain::Blob,
        }
    }

    fn subdir(self) -> &'static str {
        match self {
            ObjectKind::DirShard => "shards",
            ObjectKind::ExtentShard => "extents",
            ObjectKind::Blob => "blobs",
        }
    }

    fn ext(self) -> &'static str {
        match self {
            ObjectKind::DirShard => "shard",
            ObjectKind::ExtentShard => "ext",
            ObjectKind::Blob => "blob",
        }
    }
}

/// Transport-neutral two-family remote object fetcher (unchanged in Phase 2).
pub trait ObjectFetcher: Send + Sync {
    fn fetch_metadata(&self, kind: MetaKind, id: Hash256) -> Result<Vec<u8>, CasError>;
    fn fetch_payload(&self, id: Hash256, staging: &mut StagingWriter) -> Result<(), CasError>;

    /// Optional read-only fetch of a pre-built `MKTG` v1 sidecar trigram index for `target_shard_id`.
    /// Callers MUST validate both the `MKTG` binary structure and `DocTable` completeness against
    /// the Merkle `DirShard` tree before trusting or persisting the returned bytes.
    fn fetch_trigram_index(&self, target_shard_id: Hash256) -> Result<Vec<u8>, CasError> {
        Err(CasError::NotFound(target_shard_id))
    }
}

/// Default local-only fetcher that returns `CasError::NotFound` on any miss.
#[derive(Debug, Default)]
pub struct NoopFetcher;

impl ObjectFetcher for NoopFetcher {
    fn fetch_metadata(&self, _kind: MetaKind, id: Hash256) -> Result<Vec<u8>, CasError> {
        Err(CasError::NotFound(id))
    }

    fn fetch_payload(&self, id: Hash256, _staging: &mut StagingWriter) -> Result<(), CasError> {
        Err(CasError::NotFound(id))
    }
}

/// Streaming writer into `<cas_root>/tmp/` that hashes payload bytes on the fly.
pub struct StagingWriter {
    file: Option<File>,
    path: PathBuf,
    hasher: DomainHasher,
    len: u64,
    committed: bool,
}

impl StagingWriter {
    fn create(tmp_dir: &Path, seq: u64, domain: Domain) -> io::Result<Self> {
        let path = tmp_dir.join(format!("stage-{}-{seq}.tmp", std::process::id()));
        let file = OpenOptions::new()
            .write(true)
            .create_new(true)
            .open(&path)?;
        Ok(Self {
            file: Some(file),
            path,
            hasher: DomainHasher::new(domain),
            len: 0,
            committed: false,
        })
    }

    pub fn bytes_written(&self) -> u64 {
        self.len
    }

    fn finish(mut self, do_fsync: bool) -> io::Result<(PathBuf, Hash256, u64)> {
        let mut file = self.file.take().expect("StagingWriter already finished");
        file.flush()?;
        if do_fsync {
            file.sync_data()?;
        }
        // Make read-only and close the writable fd before rename/verity.
        let perms = fs::Permissions::from_mode(0o444);
        file.set_permissions(perms)?;
        drop(file);
        let len = self.len;
        let path = self.path.clone();
        self.committed = true;
        let dummy = DomainHasher::new(Domain::Blob);
        let hasher = std::mem::replace(&mut self.hasher, dummy);
        Ok((path, hasher.finalize(), len))
    }
}

impl Write for StagingWriter {
    fn write(&mut self, buf: &[u8]) -> io::Result<usize> {
        let f = self.file.as_mut().expect("StagingWriter closed");
        let n = f.write(buf)?;
        self.hasher.update(&buf[..n]);
        self.len += n as u64;
        Ok(n)
    }

    fn flush(&mut self) -> io::Result<()> {
        self.file.as_mut().expect("StagingWriter closed").flush()
    }
}

impl Drop for StagingWriter {
    fn drop(&mut self) {
        self.file.take();
        if !self.committed {
            let _ = fs::remove_file(&self.path);
        }
    }
}

/// Configuration for `CasStore`.
#[derive(Debug, Clone)]
pub struct CasConfig {
    pub root: PathBuf,
    pub shard_cache_bytes: usize,
    pub durable_fsync: bool,
    pub fault_timeout: Option<Duration>,
}

impl CasConfig {
    pub fn new(root: impl Into<PathBuf>) -> Self {
        Self {
            root: root.into(),
            shard_cache_bytes: 256 * 1024 * 1024,
            durable_fsync: true,
            fault_timeout: Some(Duration::from_secs(30)),
        }
    }
}

#[derive(Debug, Clone, Default)]
pub struct CasStats {
    pub shard_cache: CacheStats,
    pub local_only_objects: usize,
    pub pinned_fds: usize,
    pub blob_hits: u64,
    pub blob_misses: u64,
    pub shard_faults: u64,
    pub blob_faults: u64,
}

#[derive(Debug, Clone, Default)]
pub struct GcReport {
    pub kept_objects: usize,
    pub evicted_objects: usize,
    pub reclaimed_bytes: u64,
}

/// Active GC pin guard held by every open `CasFd`.
pub struct GcPinGuard {
    key: (ObjectKind, Hash256),
    pins: Arc<Mutex<HashMap<(ObjectKind, Hash256), usize>>>,
}

impl Drop for GcPinGuard {
    fn drop(&mut self) {
        let mut map = self.pins.lock();
        if let Some(cnt) = map.get_mut(&self.key) {
            *cnt -= 1;
            if *cnt == 0 {
                map.remove(&self.key);
            }
        }
    }
}

/// Open, immutable `O_RDONLY` file descriptor pinned against GC eviction while held.
pub struct CasFd {
    file: File,
    id: Hash256,
    size: u64,
    _pin: GcPinGuard,
}

impl CasFd {
    #[inline]
    pub fn file(&self) -> &File {
        &self.file
    }

    #[inline]
    pub fn as_raw_fd(&self) -> i32 {
        self.file.as_raw_fd()
    }

    #[inline]
    pub fn id(&self) -> Hash256 {
        self.id
    }

    #[inline]
    pub fn size(&self) -> u64 {
        self.size
    }

    pub fn try_clone_file(&self) -> io::Result<File> {
        self.file.try_clone()
    }
}

/// O(1) `FICLONE` reflink on XFS/btrfs, falling back transparently to `copy_file_range` on ext4.
pub fn ficlone_or_copy(src: &File, dst: &File, len: u64) -> io::Result<bool> {
    #[cfg(target_os = "linux")]
    {
        // Linux FICLONE = _IOW(0x94, 9, int) = 0x40049409
        const FICLONE: libc::c_ulong = 0x4004_9409;
        let rc = unsafe { libc::ioctl(dst.as_raw_fd(), FICLONE as _, src.as_raw_fd()) };
        if rc == 0 {
            return Ok(true);
        }
        let err = io::Error::last_os_error();
        let raw = err.raw_os_error().unwrap_or(0);
        if raw != libc::EOPNOTSUPP && raw != libc::EXDEV && raw != libc::EINVAL {
            return Err(err);
        }
    }

    // Fallback: kernel-space copy_file_range loop (or read/write fallback if needed).
    let mut off_in: libc::loff_t = 0;
    let mut off_out: libc::loff_t = 0;
    let mut remaining = len;
    while remaining > 0 {
        let chunk = remaining.min(16 * 1024 * 1024) as usize;
        #[cfg(target_os = "linux")]
        let copied = unsafe {
            libc::copy_file_range(
                src.as_raw_fd(),
                &mut off_in,
                dst.as_raw_fd(),
                &mut off_out,
                chunk,
                0,
            )
        };
        #[cfg(not(target_os = "linux"))]
        let copied: isize = -1;

        if copied > 0 {
            remaining -= copied as u64;
        } else if copied == 0 {
            break;
        } else {
            let e = io::Error::last_os_error();
            if e.kind() == io::ErrorKind::Interrupted {
                continue;
            }
            // Final portable pread/pwrite fallback.
            let mut buf = vec![0u8; chunk.min(256 * 1024)];
            let mut pos = off_in as u64;
            while remaining > 0 {
                let to_read = (remaining as usize).min(buf.len());
                let n = pread_exact_or_eof(src, &mut buf[..to_read], pos)?;
                if n == 0 {
                    break;
                }
                pwrite_all(dst, &buf[..n], pos)?;
                pos += n as u64;
                remaining -= n as u64;
            }
            break;
        }
    }
    Ok(false)
}

fn pread_exact_or_eof(file: &File, buf: &mut [u8], offset: u64) -> io::Result<usize> {
    use std::os::unix::fs::FileExt;
    let mut total = 0;
    while total < buf.len() {
        let n = file.read_at(&mut buf[total..], offset + total as u64)?;
        if n == 0 {
            break;
        }
        total += n;
    }
    Ok(total)
}

fn pwrite_all(file: &File, buf: &[u8], offset: u64) -> io::Result<()> {
    use std::os::unix::fs::FileExt;
    let mut total = 0;
    while total < buf.len() {
        let n = file.write_at(&buf[total..], offset + total as u64)?;
        if n == 0 {
            return Err(io::Error::new(io::ErrorKind::WriteZero, "short pwrite"));
        }
        total += n;
    }
    Ok(())
}

fn fsync_dir(dir: &Path) -> io::Result<()> {
    let f = File::open(dir)?;
    f.sync_all()
}

fn rename_noreplace(src: &Path, dst: &Path) -> io::Result<()> {
    let c_src = CString::new(src.as_os_str().as_bytes())
        .map_err(|_| io::Error::new(io::ErrorKind::InvalidInput, "NUL in src path"))?;
    let c_dst = CString::new(dst.as_os_str().as_bytes())
        .map_err(|_| io::Error::new(io::ErrorKind::InvalidInput, "NUL in dst path"))?;

    #[cfg(target_os = "linux")]
    {
        const RENAME_NOREPLACE: libc::c_uint = 1;
        let rc = unsafe {
            libc::syscall(
                libc::SYS_renameat2,
                libc::AT_FDCWD,
                c_src.as_ptr(),
                libc::AT_FDCWD,
                c_dst.as_ptr(),
                RENAME_NOREPLACE,
            )
        };
        if rc == 0 {
            return Ok(());
        }
        let err = io::Error::last_os_error();
        if err.raw_os_error() != Some(libc::ENOSYS) && err.raw_os_error() != Some(libc::EINVAL) {
            return Err(err);
        }
    }

    // Portable POSIX atomic non-overwriting publish via hard link + unlink.
    let rc = unsafe { libc::link(c_src.as_ptr(), c_dst.as_ptr()) };
    if rc == 0 {
        let _ = fs::remove_file(src);
        Ok(())
    } else {
        Err(io::Error::last_os_error())
    }
}

fn verify_file_digest(path: &Path, domain: Domain, expected: Hash256) -> io::Result<bool> {
    let mut f = File::open(path)?;
    let mut hasher = DomainHasher::new(domain);
    let mut buf = [0u8; 64 * 1024];
    loop {
        let n = f.read(&mut buf)?;
        if n == 0 {
            break;
        }
        hasher.update(&buf[..n]);
    }
    Ok(hasher.finalize() == expected)
}

pub struct CasStore {
    cfg: CasConfig,
    tmp_dir: PathBuf,
    roots_dir: PathBuf,
    fetcher: Arc<dyn ObjectFetcher>,
    shard_cache: ShardCache,
    shard_flights: SingleFlight<Hash256, Arc<ValidatedShard>>,
    extent_flights: SingleFlight<Hash256, Arc<ValidatedExtent>>,
    blob_flights: SingleFlight<Hash256, u64>,
    active_pins: Arc<Mutex<HashMap<(ObjectKind, Hash256), usize>>>,
    local_only: RwLock<HashSet<(ObjectKind, Hash256)>>,
    /// Metadata shards whose transitive closure has been verified present in this CAS.
    complete_meta: RwLock<HashSet<(ObjectKind, Hash256)>>,
    /// Coordinates GC mark/sweep (`write`) against object publish, pinning, and root updates (`read`).
    gc_lock: RwLock<()>,
    root_lock: Mutex<()>,
    seq: AtomicU64,
    blob_hits: AtomicU64,
    blob_misses: AtomicU64,
    shard_faults: AtomicU64,
    blob_faults: AtomicU64,
}

impl CasStore {
    pub fn open(cfg: CasConfig, fetcher: Arc<dyn ObjectFetcher>) -> Result<Arc<Self>, CasError> {
        let tmp_dir = cfg.root.join("tmp");
        let roots_dir = cfg.root.join("roots");
        for d in [
            cfg.root.join("shards"),
            cfg.root.join("extents"),
            cfg.root.join("blobs"),
            cfg.root.join("indexes").join("blobs"),
            cfg.root.join("indexes").join("by-root").join("v1"),
            roots_dir.clone(),
            tmp_dir.clone(),
        ] {
            fs::create_dir_all(&d)?;
        }

        // Crash recovery: sweep orphaned staging files left in `tmp/` ONLY from dead PIDs
        // (preserving any live sibling process's in-flight staging files).
        if let Ok(rd) = fs::read_dir(&tmp_dir) {
            for ent in rd.flatten() {
                let p = ent.path();
                if is_tmp_file_from_dead_pid(&p) {
                    let _ = fs::remove_file(p);
                }
            }
        }

        let shard_cache = ShardCache::new(cfg.shard_cache_bytes);
        Ok(Arc::new(Self {
            cfg,
            tmp_dir,
            roots_dir,
            fetcher,
            shard_cache,
            shard_flights: SingleFlight::default(),
            extent_flights: SingleFlight::default(),
            blob_flights: SingleFlight::default(),
            active_pins: Arc::new(Mutex::new(HashMap::new())),
            local_only: RwLock::new(HashSet::new()),
            complete_meta: RwLock::new(HashSet::new()),
            gc_lock: RwLock::new(()),
            root_lock: Mutex::new(()),
            seq: AtomicU64::new(1),
            blob_hits: AtomicU64::new(0),
            blob_misses: AtomicU64::new(0),
            shard_faults: AtomicU64::new(0),
            blob_faults: AtomicU64::new(0),
        }))
    }

    pub fn root(&self) -> &Path {
        &self.cfg.root
    }

    pub fn object_path(&self, kind: ObjectKind, id: Hash256) -> PathBuf {
        let hex = id.to_hex();
        self.cfg
            .root
            .join(kind.subdir())
            .join(&hex[0..2])
            .join(&hex[2..4])
            .join(format!("{hex}.{}", kind.ext()))
    }

    fn ensure_fanout_dirs(&self, final_path: &Path) -> io::Result<()> {
        let p2 = final_path.parent().expect("fanout p2");
        let p1 = p2.parent().expect("fanout p1");
        let root_sub = p1.parent().expect("subdir");

        let created_p1 = !p1.exists();
        let created_p2 = !p2.exists();
        if created_p2 {
            fs::create_dir_all(p2)?;
            if self.cfg.durable_fsync {
                if created_p1 {
                    let _ = fsync_dir(root_sub);
                }
                let _ = fsync_dir(p1);
            }
        }
        Ok(())
    }

    fn pin_object(&self, kind: ObjectKind, id: Hash256) -> GcPinGuard {
        let _gc = self.gc_lock.read();
        let key = (kind, id);
        let mut map = self.active_pins.lock();
        *map.entry(key).or_insert(0) += 1;
        GcPinGuard {
            key,
            pins: Arc::clone(&self.active_pins),
        }
    }

    fn commit_staged(
        &self,
        tmp_path: &Path,
        kind: ObjectKind,
        id: Hash256,
        mark_local_only: bool,
    ) -> Result<PathBuf, CasError> {
        let _gc = self.gc_lock.read();
        self.commit_staged_locked(tmp_path, kind, id, mark_local_only)
    }

    /// Must be called while holding `self.gc_lock.read()`.
    fn commit_staged_locked(
        &self,
        tmp_path: &Path,
        kind: ObjectKind,
        id: Hash256,
        mark_local_only: bool,
    ) -> Result<PathBuf, CasError> {
        let final_path = self.object_path(kind, id);
        self.ensure_fanout_dirs(&final_path)?;

        // Register local_only BEFORE publishing on disk (under gc_lock.read()) so no concurrent
        // gc_sweep can observe the published file without also seeing it protected in local_only.
        let inserted_local_only = if mark_local_only {
            self.local_only.write().insert((kind, id))
        } else {
            false
        };

        let publish_res = match rename_noreplace(tmp_path, &final_path) {
            Ok(()) => {
                if self.cfg.durable_fsync {
                    fsync_dir(final_path.parent().unwrap()).map_err(CasError::Io)
                } else {
                    Ok(())
                }
            }
            Err(e) if e.kind() == io::ErrorKind::AlreadyExists => {
                // Verify existing winner before trusting it; replace if corrupt!
                if verify_file_digest(&final_path, kind.domain(), id).unwrap_or(false) {
                    let _ = fs::remove_file(tmp_path);
                    Ok(())
                } else {
                    let _ = fs::remove_file(&final_path);
                    rename_noreplace(tmp_path, &final_path)
                        .and_then(|()| {
                            if self.cfg.durable_fsync {
                                fsync_dir(final_path.parent().unwrap())
                            } else {
                                Ok(())
                            }
                        })
                        .map_err(CasError::Io)
                }
            }
            Err(e) => {
                let _ = fs::remove_file(tmp_path);
                Err(CasError::Io(e))
            }
        };

        if let Err(e) = publish_res {
            if inserted_local_only {
                self.local_only.write().remove(&(kind, id));
            }
            return Err(e);
        }

        Ok(final_path)
    }

    /// Publish a validated `DirShard` locally (marked local-only / non-evictable).
    pub fn put_dir_shard_local(&self, bytes: Vec<u8>) -> Result<Arc<ValidatedShard>, CasError> {
        let validated = Arc::new(ValidatedShard::parse(Arc::from(bytes), None)?);
        let id = validated.id();
        self.write_and_publish_bytes(ObjectKind::DirShard, id, validated.as_bytes(), true)?;
        self.shard_cache.put_dir(Arc::clone(&validated));
        Ok(validated)
    }

    /// Publish a validated `ExtentShard` locally (marked local-only / non-evictable).
    pub fn put_extent_shard_local(
        &self,
        bytes: Vec<u8>,
    ) -> Result<Arc<ValidatedExtent>, CasError> {
        let arc: Arc<[u8]> = Arc::from(bytes);
        let validated = Arc::new(ValidatedExtent::parse(Arc::clone(&arc), None, None)?);
        let id = validated.id();
        self.write_and_publish_bytes(ObjectKind::ExtentShard, id, &arc, true)?;
        self.shard_cache.put_extent(Arc::clone(&validated));
        Ok(validated)
    }

    /// Publish raw bytes as a local-only CAS blob (streaming BLAKE3, crash-safe).
    pub fn put_blob_bytes_local(&self, data: &[u8]) -> Result<Hash256, CasError> {
        let seq = self.seq.fetch_add(1, Ordering::Relaxed);
        let mut writer = StagingWriter::create(&self.tmp_dir, seq, Domain::Blob)?;
        writer.write_all(data)?;
        let (tmp_path, id, _len) = writer.finish(self.cfg.durable_fsync)?;
        self.commit_staged(&tmp_path, ObjectKind::Blob, id, true)?;
        Ok(id)
    }

    /// Promote a file (e.g. a frozen immutable snapshot clone) into the CAS via `FICLONE`
    /// (zero data copy on XFS/btrfs) or `copy_file_range`, streaming BLAKE3 verification,
    /// `fdatasync`, `RENAME_NOREPLACE`, and directory `fsync`.
    pub fn put_blob_from_file_local(&self, src: &File) -> Result<(Hash256, u64), CasError> {
        self.put_blob_from_file_local_inner(src, false)
    }

    /// Single-pass variant of `put_blob_from_file_local` that returns `(Hash256::ZERO, len)`
    /// without publishing a CAS blob if every byte in the file is `0x00` (sparse hole).
    pub fn put_blob_from_file_local_or_zero(&self, src: &File) -> Result<(Hash256, u64), CasError> {
        self.put_blob_from_file_local_inner(src, true)
    }

    fn put_blob_from_file_local_inner(
        &self,
        src: &File,
        skip_if_all_zero: bool,
    ) -> Result<(Hash256, u64), CasError> {
        let len = src.metadata()?.len();
        let seq = self.seq.fetch_add(1, Ordering::Relaxed);
        let tmp_path = self
            .tmp_dir
            .join(format!("promote-{}-{seq}.tmp", std::process::id()));

        let dst = OpenOptions::new()
            .write(true)
            .read(true)
            .create_new(true)
            .open(&tmp_path)?;

        if let Err(e) = ficlone_or_copy(src, &dst, len) {
            drop(dst);
            let _ = fs::remove_file(&tmp_path);
            return Err(CasError::Io(e));
        }

        // Hash the exact staged length (also guards against a source that grew before FICLONE).
        let actual_len = dst.metadata()?.len();
        let mut hasher = DomainHasher::new(Domain::Blob);
        let mut buf = [0u8; 64 * 1024];
        let mut pos = 0u64;
        let mut all_zero = skip_if_all_zero;
        while pos < actual_len {
            let to_read = ((actual_len - pos) as usize).min(buf.len());
            let n = pread_exact_or_eof(&dst, &mut buf[..to_read], pos)?;
            if n == 0 {
                break;
            }
            if all_zero && buf[..n].iter().any(|&b| b != 0) {
                all_zero = false;
            }
            hasher.update(&buf[..n]);
            pos += n as u64;
        }
        if all_zero {
            drop(dst);
            let _ = fs::remove_file(&tmp_path);
            return Ok((Hash256::ZERO, actual_len));
        }
        let id = hasher.finalize();

        if self.cfg.durable_fsync {
            dst.sync_data()?;
        }
        dst.set_permissions(fs::Permissions::from_mode(0o444))?;
        drop(dst);

        self.commit_staged(&tmp_path, ObjectKind::Blob, id, true)?;
        Ok((id, actual_len))
    }

    fn write_and_publish_bytes(
        &self,
        kind: ObjectKind,
        expected_id: Hash256,
        bytes: &[u8],
        mark_local_only: bool,
    ) -> Result<PathBuf, CasError> {
        let tmp_path = self.stage_verified_bytes(kind, expected_id, bytes)?;
        self.commit_staged(&tmp_path, kind, expected_id, mark_local_only)
    }

    fn stage_verified_bytes(
        &self,
        kind: ObjectKind,
        expected_id: Hash256,
        bytes: &[u8],
    ) -> Result<PathBuf, CasError> {
        let seq = self.seq.fetch_add(1, Ordering::Relaxed);
        let mut writer = StagingWriter::create(&self.tmp_dir, seq, kind.domain())?;
        writer.write_all(bytes)?;
        let (tmp_path, actual_id, _len) = writer.finish(self.cfg.durable_fsync)?;
        if actual_id != expected_id {
            let _ = fs::remove_file(&tmp_path);
            return Err(CasError::DigestMismatch {
                expected: expected_id,
                actual: actual_id,
            });
        }
        Ok(tmp_path)
    }

    /// Persist a durable named root pin (`roots/<name>.root`) for snapshots / ingested trees.
    pub fn pin_root(&self, name: &str, root_id: Hash256) -> Result<(), CasError> {
        validate_root_name(name)?;
        let _gc = self.gc_lock.read();
        let _guard = self.root_lock.lock();
        let seq = self.seq.fetch_add(1, Ordering::Relaxed);
        let tmp = self.tmp_dir.join(format!("root-{seq}.tmp"));
        let dst = self.roots_dir.join(format!("{name}.root"));
        {
            let mut f = OpenOptions::new()
                .write(true)
                .create_new(true)
                .open(&tmp)?;
            writeln!(f, "{}", root_id.to_hex())?;
            if self.cfg.durable_fsync {
                f.sync_data()?;
            }
        }
        fs::rename(&tmp, &dst)?;
        if self.cfg.durable_fsync {
            fsync_dir(&self.roots_dir)?;
        }
        Ok(())
    }

    /// Principal-scoped, compare-and-swap root pin (prevents path traversal & cross-tenant overwrite).
    pub fn pin_root_cas(
        &self,
        principal: &str,
        name: &str,
        expected_old: Hash256,
        new_root: Hash256,
    ) -> Result<(), CasError> {
        validate_root_name(principal)?;
        validate_root_name(name)?;
        let _gc = self.gc_lock.read();
        if !self.is_object_complete_locked(ObjectKind::DirShard, new_root) {
            return Err(CasError::MissingChild(new_root));
        }

        let _guard = self.root_lock.lock();
        let pdir = self.roots_dir.join(principal);
        if !pdir.exists() {
            fs::create_dir_all(&pdir)?;
            if self.cfg.durable_fsync {
                fsync_dir(&self.roots_dir)?;
            }
        }
        let dst = pdir.join(format!("{name}.root"));

        // Read existing value without following symlinks (`O_NOFOLLOW`).
        let existing = read_root_nofollow(&dst)?;
        match existing {
            Some(cur) => {
                if cur == new_root {
                    return Ok(()); // Idempotent retry
                }
                if expected_old != cur {
                    return Err(CasError::PinConflict);
                }
            }
            None => {
                if !expected_old.is_zero() {
                    return Err(CasError::PinConflict);
                }
            }
        }

        let seq = self.seq.fetch_add(1, Ordering::Relaxed);
        let tmp = self.tmp_dir.join(format!("root-cas-{seq}.tmp"));
        {
            let mut f = OpenOptions::new()
                .write(true)
                .create_new(true)
                .open(&tmp)?;
            writeln!(f, "{}", new_root.to_hex())?;
            if self.cfg.durable_fsync {
                f.sync_data()?;
            }
        }
        fs::rename(&tmp, &dst)?;
        if self.cfg.durable_fsync {
            fsync_dir(&pdir)?;
        }
        Ok(())
    }

    /// Read a principal-scoped named root pin without following symlinks.
    pub fn get_root(&self, principal: &str, name: &str) -> Result<Option<Hash256>, CasError> {
        validate_root_name(principal)?;
        validate_root_name(name)?;
        let dst = self.roots_dir.join(principal).join(format!("{name}.root"));
        read_root_nofollow(&dst)
    }

    /// Acquire a GC pin lease for an object (used by active RPC upload sessions).
    pub fn pin_object_lease(&self, kind: ObjectKind, id: Hash256) -> GcPinGuard {
        self.pin_object(kind, id)
    }

    /// Local-only non-fetching `DirShard` lookup (RAM cache or local NVMe; never calls `ObjectFetcher`).
    pub fn try_get_local_dir_shard(&self, id: Hash256) -> Option<Arc<ValidatedShard>> {
        if let Some(hit) = self.shard_cache.get_dir(&id) {
            return Some(hit);
        }
        let _pin = self.pin_object(ObjectKind::DirShard, id);
        self.try_get_local_dir_shard_no_pin(id)
    }

    /// Must be called while holding either an active pin for `id` or `self.gc_lock.read()`.
    fn try_get_local_dir_shard_no_pin(&self, id: Hash256) -> Option<Arc<ValidatedShard>> {
        if let Some(hit) = self.shard_cache.get_dir(&id) {
            return Some(hit);
        }
        let path = self.object_path(ObjectKind::DirShard, id);
        let raw = fs::read(&path).ok()?;
        let validated = Arc::new(ValidatedShard::parse(Arc::from(raw), Some(id)).ok()?);
        self.shard_cache.put_dir(Arc::clone(&validated));
        Some(validated)
    }

    /// Local-only non-fetching `ExtentShard` lookup.
    pub fn try_get_local_extent_shard(
        &self,
        id: Hash256,
        expected_file_size: Option<u64>,
    ) -> Option<Arc<ValidatedExtent>> {
        if let Some(hit) = self.shard_cache.get_extent(&id) {
            if expected_file_size.is_none_or(|e| e == hit.file_size()) {
                return Some(hit);
            }
            return None;
        }
        let _pin = self.pin_object(ObjectKind::ExtentShard, id);
        self.try_get_local_extent_shard_no_pin(id, expected_file_size)
    }

    /// Must be called while holding either an active pin for `id` or `self.gc_lock.read()`.
    fn try_get_local_extent_shard_no_pin(
        &self,
        id: Hash256,
        expected_file_size: Option<u64>,
    ) -> Option<Arc<ValidatedExtent>> {
        if let Some(hit) = self.shard_cache.get_extent(&id) {
            if expected_file_size.is_none_or(|e| e == hit.file_size()) {
                return Some(hit);
            }
            return None;
        }
        let path = self.object_path(ObjectKind::ExtentShard, id);
        let raw = fs::read(&path).ok()?;
        let ext = Arc::new(ValidatedExtent::parse(Arc::from(raw), Some(id), None).ok()?);
        self.shard_cache.put_extent(Arc::clone(&ext));
        if expected_file_size.is_none_or(|e| e == ext.file_size()) {
            Some(ext)
        } else {
            None
        }
    }

    /// Local-only non-fetching `CasFd` open (atomic pin-then-open, zero `stat` TOCTOU race).
    pub fn try_open_local_blob(&self, id: Hash256) -> Option<CasFd> {
        let pin = self.pin_object(ObjectKind::Blob, id);
        let path = self.object_path(ObjectKind::Blob, id);
        let file = File::open(&path).ok()?;
        let size = file.metadata().ok()?.len();
        self.blob_hits.fetch_add(1, Ordering::Relaxed);
        Some(CasFd {
            file,
            id,
            size,
            _pin: pin,
        })
    }

    /// Create a streaming `StagingWriter` for an incoming remote `OP_PUT_BLOB`.
    pub fn begin_blob_staging(&self) -> io::Result<StagingWriter> {
        let seq = self.seq.fetch_add(1, Ordering::Relaxed);
        StagingWriter::create(&self.tmp_dir, seq, Domain::Blob)
    }

    /// Verify and publish a staged remote blob (`expected_id`, `expected_len`).
    pub fn finish_blob_staging(
        &self,
        staging: StagingWriter,
        expected_id: Hash256,
        expected_len: u64,
    ) -> Result<(), CasError> {
        let (tmp_path, actual_id, actual_len) = staging.finish(self.cfg.durable_fsync)?;
        if actual_len != expected_len {
            let _ = fs::remove_file(&tmp_path);
            return Err(CasError::Format(FormatError::LengthMismatch {
                header: expected_len as usize,
                actual: actual_len as usize,
            }));
        }
        if actual_id != expected_id {
            let _ = fs::remove_file(&tmp_path);
            return Err(CasError::DigestMismatch {
                expected: expected_id,
                actual: actual_id,
            });
        }
        self.commit_staged(&tmp_path, ObjectKind::Blob, expected_id, true)?;
        Ok(())
    }

    /// Server-side closure-checked publication of a `DirShard`: rejects with `MissingChild`
    /// unless every direct referenced child shard/extent/blob is already complete on this server.
    pub fn put_dir_shard_checked(
        &self,
        expected_id: Hash256,
        bytes: Vec<u8>,
    ) -> Result<Arc<ValidatedShard>, CasError> {
        let validated = Arc::new(ValidatedShard::parse(Arc::from(bytes), Some(expected_id))?);
        let tmp_path =
            self.stage_verified_bytes(ObjectKind::DirShard, expected_id, validated.as_bytes())?;
        let _gc = self.gc_lock.read();
        for e in validated.iter() {
            let complete = match e.kind {
                EntryKind::RadixChild | EntryKind::Dir => {
                    self.is_object_complete_locked(ObjectKind::DirShard, e.target_id)
                }
                EntryKind::File => {
                    if (e.flags & ENTRY_FLAG_INLINE) != 0 {
                        true
                    } else if (e.flags & ENTRY_FLAG_CHUNKED) != 0 {
                        self.is_object_complete_locked(ObjectKind::ExtentShard, e.target_id)
                    } else {
                        self.is_object_complete_locked(ObjectKind::Blob, e.target_id)
                    }
                }
                EntryKind::Symlink => true,
            };
            if !complete {
                let _ = fs::remove_file(&tmp_path);
                return Err(CasError::MissingChild(e.target_id));
            }
        }
        self.commit_staged_locked(&tmp_path, ObjectKind::DirShard, expected_id, true)?;
        self.complete_meta
            .write()
            .insert((ObjectKind::DirShard, expected_id));
        self.shard_cache.put_dir(Arc::clone(&validated));
        Ok(validated)
    }

    /// Server-side closure-checked publication of an `ExtentShard`.
    pub fn put_extent_shard_checked(
        &self,
        expected_id: Hash256,
        bytes: Vec<u8>,
    ) -> Result<Arc<ValidatedExtent>, CasError> {
        let arc: Arc<[u8]> = Arc::from(bytes);
        let validated = Arc::new(ValidatedExtent::parse(Arc::clone(&arc), Some(expected_id), None)?);
        let tmp_path = self.stage_verified_bytes(ObjectKind::ExtentShard, expected_id, &arc)?;
        let _gc = self.gc_lock.read();
        for i in 0..validated.chunk_count() {
            let cid = validated.chunk_id(i);
            if !cid.is_zero() && !self.is_object_complete_locked(ObjectKind::Blob, cid) {
                let _ = fs::remove_file(&tmp_path);
                return Err(CasError::MissingChild(cid));
            }
        }
        self.commit_staged_locked(&tmp_path, ObjectKind::ExtentShard, expected_id, true)?;
        self.complete_meta
            .write()
            .insert((ObjectKind::ExtentShard, expected_id));
        self.shard_cache.put_extent(Arc::clone(&validated));
        Ok(validated)
    }

    /// Returns true iff `id` is present on disk AND (for metadata shards) its entire transitive
    /// closure has been iteratively verified present on this store.
    pub fn is_object_complete(&self, kind: ObjectKind, id: Hash256) -> bool {
        let _gc = self.gc_lock.read();
        self.is_object_complete_locked(kind, id)
    }

    /// Must be called while holding `self.gc_lock.read()`.
    fn is_object_complete_locked(&self, kind: ObjectKind, id: Hash256) -> bool {
        match kind {
            ObjectKind::Blob => self.object_path(ObjectKind::Blob, id).is_file(),
            ObjectKind::ExtentShard => {
                if self.complete_meta.read().contains(&(kind, id)) {
                    return true;
                }
                let Some(ext) = self.try_get_local_extent_shard_no_pin(id, None) else {
                    return false;
                };
                for i in 0..ext.chunk_count() {
                    let cid = ext.chunk_id(i);
                    if !cid.is_zero() && !self.object_path(ObjectKind::Blob, cid).is_file() {
                        return false;
                    }
                }
                self.complete_meta.write().insert((kind, id));
                true
            }
            ObjectKind::DirShard => {
                if self.complete_meta.read().contains(&(kind, id)) {
                    return true;
                }
                self.verify_dir_closure_iterative_locked(id)
            }
        }
    }

    fn verify_dir_closure_iterative_locked(&self, root_id: Hash256) -> bool {
        let max_depth = MAX_NAMESPACE_DEPTH + MAX_ROUTING_DEPTH;
        let mut stack: Vec<(Hash256, usize)> = vec![(root_id, 0)];
        let mut verified_dirs: Vec<Hash256> = Vec::new();
        let mut seen: HashSet<Hash256> = HashSet::new();

        while let Some((sid, depth)) = stack.pop() {
            if depth > max_depth {
                return false;
            }
            if !seen.insert(sid) {
                continue;
            }
            if self
                .complete_meta
                .read()
                .contains(&(ObjectKind::DirShard, sid))
            {
                continue;
            }
            let Some(shard) = self.try_get_local_dir_shard_no_pin(sid) else {
                return false;
            };
            for e in shard.iter() {
                match e.kind {
                    EntryKind::RadixChild | EntryKind::Dir => {
                        stack.push((e.target_id, depth + 1));
                    }
                    EntryKind::File => {
                        if (e.flags & ENTRY_FLAG_INLINE) != 0 {
                            continue;
                        }
                        if (e.flags & ENTRY_FLAG_CHUNKED) != 0 {
                            if !self
                                .is_object_complete_locked(ObjectKind::ExtentShard, e.target_id)
                            {
                                return false;
                            }
                        } else if !self.object_path(ObjectKind::Blob, e.target_id).is_file() {
                            return false;
                        }
                    }
                    EntryKind::Symlink => {}
                }
            }
            verified_dirs.push(sid);
        }

        let mut cm = self.complete_meta.write();
        for sid in verified_dirs {
            cm.insert((ObjectKind::DirShard, sid));
        }
        true
    }

    /// Load a validated `DirShard` from RAM cache -> local NVMe CAS -> single-flight `ObjectFetcher`.
    pub fn ensure_dir_shard(&self, id: Hash256) -> Result<Arc<ValidatedShard>, CasError> {
        if let Some(hit) = self.shard_cache.get_dir(&id) {
            return Ok(hit);
        }

        // Check local CAS disk first (under pin so GC cannot race open).
        let _pin = self.pin_object(ObjectKind::DirShard, id);
        let path = self.object_path(ObjectKind::DirShard, id);
        if let Ok(raw) = fs::read(&path) {
            let validated = Arc::new(ValidatedShard::parse(Arc::from(raw), Some(id))?);
            self.shard_cache.put_dir(Arc::clone(&validated));
            return Ok(validated);
        }

        // Single-flight remote fetch (detached from per-waiter cancellation).
        self.shard_flights.run(id, self.cfg.fault_timeout, || {
            self.shard_faults.fetch_add(1, Ordering::Relaxed);
            let raw = self.fetcher.fetch_metadata(MetaKind::DirShard, id)?;
            let validated = Arc::new(ValidatedShard::parse(Arc::from(raw), Some(id))?);
            self.write_and_publish_bytes(ObjectKind::DirShard, id, validated.as_bytes(), false)?;
            self.shard_cache.put_dir(Arc::clone(&validated));
            Ok(validated)
        })
    }

    /// Load a validated `ExtentShard` from RAM cache -> local NVMe CAS -> single-flight `ObjectFetcher`.
    pub fn ensure_extent_shard(
        &self,
        id: Hash256,
        expected_file_size: Option<u64>,
    ) -> Result<Arc<ValidatedExtent>, CasError> {
        let validate_expected_size = |ext: Arc<ValidatedExtent>| -> Result<Arc<ValidatedExtent>, CasError> {
            if let Some(exp) = expected_file_size {
                if ext.file_size() != exp {
                    return Err(CasError::Format(FormatError::FileSizeMismatch {
                        expected: exp,
                        actual: ext.file_size(),
                    }));
                }
            }
            Ok(ext)
        };

        if let Some(hit) = self.shard_cache.get_extent(&id) {
            return validate_expected_size(hit);
        }

        let _pin = self.pin_object(ObjectKind::ExtentShard, id);
        let path = self.object_path(ObjectKind::ExtentShard, id);
        if let Ok(raw) = fs::read(&path) {
            let ext = Arc::new(ValidatedExtent::parse(Arc::from(raw), Some(id), None)?);
            self.shard_cache.put_extent(Arc::clone(&ext));
            return validate_expected_size(ext);
        }

        // Validate only intrinsic format and digest inside single-flight so every caller
        // (leader and coalesced waiters) verifies its own `expected_file_size` below.
        let ext = self.extent_flights.run(id, self.cfg.fault_timeout, || {
            self.shard_faults.fetch_add(1, Ordering::Relaxed);
            let raw = self.fetcher.fetch_metadata(MetaKind::ExtentShard, id)?;
            let arc: Arc<[u8]> = Arc::from(raw);
            let parsed = Arc::new(ValidatedExtent::parse(Arc::clone(&arc), Some(id), None)?);
            self.write_and_publish_bytes(ObjectKind::ExtentShard, id, &arc, false)?;
            self.shard_cache.put_extent(Arc::clone(&parsed));
            Ok(parsed)
        })?;
        validate_expected_size(ext)
    }

    /// Ensure a blob/chunk exists in the shared local NVMe CAS and return a GC-pinned `CasFd`.
    pub fn ensure_blob(&self, id: Hash256) -> Result<CasFd, CasError> {
        let pin = self.pin_object(ObjectKind::Blob, id);
        let path = self.object_path(ObjectKind::Blob, id);
        if let Ok(file) = File::open(&path) {
            let size = file.metadata()?.len();
            self.blob_hits.fetch_add(1, Ordering::Relaxed);
            return Ok(CasFd {
                file,
                id,
                size,
                _pin: pin,
            });
        }

        self.blob_misses.fetch_add(1, Ordering::Relaxed);
        let size = self.blob_flights.run(id, self.cfg.fault_timeout, || {
            self.blob_faults.fetch_add(1, Ordering::Relaxed);
            let seq = self.seq.fetch_add(1, Ordering::Relaxed);
            let mut staging = StagingWriter::create(&self.tmp_dir, seq, Domain::Blob)?;
            self.fetcher.fetch_payload(id, &mut staging)?;
            let (tmp_path, actual_id, len) = staging.finish(self.cfg.durable_fsync)?;
            if actual_id != id {
                let _ = fs::remove_file(&tmp_path);
                return Err(CasError::DigestMismatch {
                    expected: id,
                    actual: actual_id,
                });
            }
            self.commit_staged(&tmp_path, ObjectKind::Blob, id, false)?;
            Ok(len)
        })?;

        let file = File::open(&path)?;
        Ok(CasFd {
            file,
            id,
            size,
            _pin: pin,
        })
    }

    /// Mark-and-sweep GC over evictable (remote-cached) objects.
    ///
    /// Never evicts:
    /// - Objects reachable from `extra_roots` or `roots/*.root`
    /// - Objects currently pinned by an open `CasFd`
    /// - Local-only objects (`put_*_local`, ingested trees, un-replicated snapshots) and their children
    pub fn gc_sweep(&self, extra_roots: &[Hash256]) -> Result<GcReport, CasError> {
        let _gc_guard = self.gc_lock.write();
        let mut reachable: HashSet<(ObjectKind, Hash256)> = HashSet::new();

        // Collect all pinned roots (dynamic mount/frozen roots + durable roots/*.root + roots/<principal>/*.root).
        let mut roots: Vec<Hash256> = extra_roots.to_vec();
        collect_roots_in_dir(&self.roots_dir, &mut roots);

        for r in roots {
            self.mark_dir_tree(r, &mut reachable)?;
        }

        // Mark all non-evictable local-only objects AND their transitive children
        // (before inserting raw active_pins so DirShard/ExtentShard child traversal is never skipped).
        let locals: Vec<(ObjectKind, Hash256)> = self.local_only.read().iter().copied().collect();
        for (kind, id) in locals {
            match kind {
                ObjectKind::DirShard => self.mark_dir_tree(id, &mut reachable)?,
                ObjectKind::ExtentShard => self.mark_extent_shard(id, &mut reachable),
                ObjectKind::Blob => {
                    reachable.insert((ObjectKind::Blob, id));
                }
            }
        }

        // Include active CasFd / metadata / RPC upload pin leases.
        {
            let pins = self.active_pins.lock();
            for &k in pins.keys() {
                reachable.insert(k);
            }
        }

        let mut report = GcReport::default();
        for kind in [ObjectKind::DirShard, ObjectKind::ExtentShard, ObjectKind::Blob] {
            let base = self.cfg.root.join(kind.subdir());
            sweep_subdir(&base, kind, &reachable, &mut report)?;
        }
        self.sweep_trigram_indexes(&reachable, &mut report)?;
        self.sweep_git_map(&reachable, &mut report)?;
        if report.evicted_objects > 0 {
            self.complete_meta.write().clear();
            self.shard_cache.clear();
        }
        Ok(report)
    }

    fn sweep_git_map(
        &self,
        reachable: &HashSet<(ObjectKind, Hash256)>,
        report: &mut GcReport,
    ) -> io::Result<()> {
        // Sweep orphaned tree map entries (48B binary: [0..32] = DirShard target_id).
        let trees_root = self.cfg.root.join("git-map").join("v1").join("trees");
        sweep_git_map_dir(&trees_root, true, reachable, report)?;
        // Sweep orphaned blob map entries (41B binary: [0] = kind (1=Blob, 2=Extent), [1..33] = target_id).
        let blobs_root = self.cfg.root.join("git-map").join("v1").join("blobs");
        sweep_git_map_dir(&blobs_root, false, reachable, report)?;
        Ok(())
    }

    fn index_blob_path(&self, index_id: Hash256) -> PathBuf {
        let hex = index_id.to_hex();
        self.cfg
            .root
            .join("indexes")
            .join("blobs")
            .join(&hex[0..2])
            .join(&hex[2..4])
            .join(format!("{hex}.tgidx"))
    }

    fn index_ptr_path(&self, target_shard_id: Hash256) -> PathBuf {
        let hex = target_shard_id.to_hex();
        self.cfg
            .root
            .join("indexes")
            .join("by-root")
            .join("v1")
            .join(&hex[0..2])
            .join(&hex[2..4])
            .join(format!("{hex}.ptr"))
    }

    /// Publish a validated `MKTG` v1 trigram index locally as a content-addressed blob
    /// (`Domain::TrigramIndex`) and atomically link `indexes/by-root/v1/<target_shard_id>.ptr`.
    pub fn put_trigram_index_local(
        &self,
        target_shard_id: Hash256,
        bytes: &[u8],
    ) -> Result<Hash256, CasError> {
        let seq = self.seq.fetch_add(1, Ordering::Relaxed);
        let mut writer = StagingWriter::create(&self.tmp_dir, seq, Domain::TrigramIndex)?;
        writer.write_all(bytes)?;
        let (tmp_path, index_id, _len) = writer.finish(self.cfg.durable_fsync)?;

        let _gc = self.gc_lock.read();
        let blob_path = self.index_blob_path(index_id);
        self.ensure_fanout_dirs(&blob_path)?;
        match rename_noreplace(&tmp_path, &blob_path) {
            Ok(()) => {
                if self.cfg.durable_fsync {
                    fsync_dir(blob_path.parent().unwrap())?;
                }
            }
            Err(e) if e.kind() == io::ErrorKind::AlreadyExists => {
                if verify_file_digest(&blob_path, Domain::TrigramIndex, index_id).unwrap_or(false) {
                    let _ = fs::remove_file(&tmp_path);
                } else {
                    let _ = fs::remove_file(&blob_path);
                    rename_noreplace(&tmp_path, &blob_path)?;
                    if self.cfg.durable_fsync {
                        fsync_dir(blob_path.parent().unwrap())?;
                    }
                }
            }
            Err(e) => {
                let _ = fs::remove_file(&tmp_path);
                return Err(CasError::Io(e));
            }
        }

        let _guard = self.root_lock.lock();
        let ptr_path = self.index_ptr_path(target_shard_id);
        self.ensure_fanout_dirs(&ptr_path)?;
        let seq2 = self.seq.fetch_add(1, Ordering::Relaxed);
        let ptr_tmp = self.tmp_dir.join(format!("idxptr-{seq2}.tmp"));
        {
            let mut f = OpenOptions::new()
                .write(true)
                .create_new(true)
                .open(&ptr_tmp)?;
            writeln!(f, "{}", index_id.to_hex())?;
            if self.cfg.durable_fsync {
                f.sync_data()?;
            }
        }
        fs::rename(&ptr_tmp, &ptr_path)?;
        if self.cfg.durable_fsync {
            fsync_dir(ptr_path.parent().unwrap())?;
        }
        Ok(index_id)
    }

    /// Local-only trusted trigram index read (verifies content-addressed `Domain::TrigramIndex` digest).
    pub fn try_get_local_trigram_index(&self, target_shard_id: Hash256) -> Option<Vec<u8>> {
        let ptr_path = self.index_ptr_path(target_shard_id);
        let index_id = read_root_nofollow(&ptr_path).ok()??;
        let blob_path = self.index_blob_path(index_id);
        let bytes = fs::read(&blob_path).ok()?;
        if merklefs_format::hash_trigram_index(&bytes) != index_id {
            return None;
        }
        Some(bytes)
    }

    /// Open a local trusted trigram index file for streaming (`OP_GET_INDEX` on `merklefs-casd`).
    pub fn open_local_trigram_index_file(
        &self,
        target_shard_id: Hash256,
    ) -> Option<(File, Hash256, u64)> {
        let ptr_path = self.index_ptr_path(target_shard_id);
        let index_id = read_root_nofollow(&ptr_path).ok()??;
        let blob_path = self.index_blob_path(index_id);
        let file = File::open(&blob_path).ok()?;
        let len = file.metadata().ok()?.len();
        Some((file, index_id, len))
    }

    /// Fetch raw trigram index bytes from the configured remote `ObjectFetcher`.
    /// Does NOT persist locally until the caller verifies `MKTG` format + `DocTable` completeness!
    pub fn fetch_remote_trigram_index(&self, target_shard_id: Hash256) -> Result<Vec<u8>, CasError> {
        self.fetcher.fetch_trigram_index(target_shard_id)
    }

    fn sweep_trigram_indexes(
        &self,
        reachable: &HashSet<(ObjectKind, Hash256)>,
        report: &mut GcReport,
    ) -> io::Result<()> {
        let mut live_index_blobs: HashSet<Hash256> = HashSet::new();
        let ptr_root = self.cfg.root.join("indexes").join("by-root").join("v1");
        if let Ok(l1) = fs::read_dir(&ptr_root) {
            for d1 in l1.flatten() {
                let Ok(l2) = fs::read_dir(d1.path()) else {
                    continue;
                };
                for d2 in l2.flatten() {
                    let Ok(files) = fs::read_dir(d2.path()) else {
                        continue;
                    };
                    for ent in files.flatten() {
                        let p = ent.path();
                        let Some(stem) = p.file_stem().and_then(|s| s.to_str()) else {
                            continue;
                        };
                        let Ok(target_root) = Hash256::from_hex(stem) else {
                            continue;
                        };
                        if reachable.contains(&(ObjectKind::DirShard, target_root)) {
                            if let Ok(Some(idx_id)) = read_root_nofollow(&p) {
                                live_index_blobs.insert(idx_id);
                            }
                        } else {
                            let sz = ent.metadata().map(|m| m.len()).unwrap_or(0);
                            if fs::remove_file(&p).is_ok() {
                                report.evicted_objects += 1;
                                report.reclaimed_bytes += sz;
                            }
                        }
                    }
                }
            }
        }

        let blob_root = self.cfg.root.join("indexes").join("blobs");
        if let Ok(l1) = fs::read_dir(&blob_root) {
            for d1 in l1.flatten() {
                let Ok(l2) = fs::read_dir(d1.path()) else {
                    continue;
                };
                for d2 in l2.flatten() {
                    let Ok(files) = fs::read_dir(d2.path()) else {
                        continue;
                    };
                    for ent in files.flatten() {
                        let p = ent.path();
                        let Some(stem) = p.file_stem().and_then(|s| s.to_str()) else {
                            continue;
                        };
                        let Ok(idx_id) = Hash256::from_hex(stem) else {
                            continue;
                        };
                        if live_index_blobs.contains(&idx_id) {
                            report.kept_objects += 1;
                        } else {
                            let sz = ent.metadata().map(|m| m.len()).unwrap_or(0);
                            if fs::remove_file(&p).is_ok() {
                                report.evicted_objects += 1;
                                report.reclaimed_bytes += sz;
                            }
                        }
                    }
                }
            }
        }
        Ok(())
    }

    fn mark_extent_shard(
        &self,
        ext_id: Hash256,
        reachable: &mut HashSet<(ObjectKind, Hash256)>,
    ) {
        if !reachable.insert((ObjectKind::ExtentShard, ext_id)) {
            return;
        }
        let ep = self.object_path(ObjectKind::ExtentShard, ext_id);
        if let Ok(eraw) = fs::read(&ep) {
            if let Ok(ext) = ValidatedExtent::parse(Arc::from(eraw), Some(ext_id), None) {
                for i in 0..ext.chunk_count() {
                    let cid = ext.chunk_id(i);
                    if !cid.is_zero() {
                        reachable.insert((ObjectKind::Blob, cid));
                    }
                }
            }
        }
    }

    /// Iterative depth-bounded GC mark traversal (immune to stack overflow on deep guest trees).
    fn mark_dir_tree(
        &self,
        root_shard_id: Hash256,
        reachable: &mut HashSet<(ObjectKind, Hash256)>,
    ) -> Result<(), CasError> {
        let max_depth = MAX_NAMESPACE_DEPTH + MAX_ROUTING_DEPTH;
        let mut stack: Vec<(Hash256, usize)> = vec![(root_shard_id, 0)];

        while let Some((shard_id, depth)) = stack.pop() {
            if depth > max_depth || !reachable.insert((ObjectKind::DirShard, shard_id)) {
                continue;
            }
            let path = self.object_path(ObjectKind::DirShard, shard_id);
            let Ok(raw) = fs::read(&path) else {
                continue;
            };
            let Ok(shard) = ValidatedShard::parse(Arc::from(raw), Some(shard_id)) else {
                continue;
            };
            for e in shard.iter() {
                match e.kind {
                    EntryKind::RadixChild | EntryKind::Dir => {
                        stack.push((e.target_id, depth + 1));
                    }
                    EntryKind::File => {
                        if (e.flags & ENTRY_FLAG_INLINE) != 0 {
                            continue;
                        }
                        if (e.flags & ENTRY_FLAG_CHUNKED) != 0 {
                            self.mark_extent_shard(e.target_id, reachable);
                        } else {
                            reachable.insert((ObjectKind::Blob, e.target_id));
                        }
                    }
                    EntryKind::Symlink => {}
                }
            }
        }
        Ok(())
    }

    pub fn stats(&self) -> CasStats {
        CasStats {
            shard_cache: self.shard_cache.stats(),
            local_only_objects: self.local_only.read().len(),
            pinned_fds: self.active_pins.lock().values().sum(),
            blob_hits: self.blob_hits.load(Ordering::Relaxed),
            blob_misses: self.blob_misses.load(Ordering::Relaxed),
            shard_faults: self.shard_faults.load(Ordering::Relaxed),
            blob_faults: self.blob_faults.load(Ordering::Relaxed),
        }
    }
}

/// Strictly validate a root pin name or principal name (`^[A-Za-z0-9_-][A-Za-z0-9._-]{0,63}$`).
/// Rejects path traversal (`..`, `/`, `\`, NUL) at the store boundary.
pub fn validate_root_name(name: &str) -> Result<(), CasError> {
    let b = name.as_bytes();
    if b.is_empty() || b.len() > 64 {
        return Err(CasError::InvalidRootName("name length must be 1..=64"));
    }
    if !matches!(b[0], b'A'..=b'Z' | b'a'..=b'z' | b'0'..=b'9' | b'_' | b'-') {
        return Err(CasError::InvalidRootName("must start with alphanumeric, '_' or '-'"));
    }
    if !b
        .iter()
        .all(|&c| matches!(c, b'A'..=b'Z' | b'a'..=b'z' | b'0'..=b'9' | b'.' | b'_' | b'-'))
    {
        return Err(CasError::InvalidRootName("illegal character in root name"));
    }
    if name.contains("..") {
        return Err(CasError::InvalidRootName("must not contain '..'"));
    }
    Ok(())
}

fn read_root_nofollow(path: &Path) -> Result<Option<Hash256>, CasError> {
    use std::os::unix::fs::OpenOptionsExt;
    match OpenOptions::new()
        .read(true)
        .custom_flags(libc::O_NOFOLLOW)
        .open(path)
    {
        Ok(mut f) => {
            let mut buf = [0u8; 128];
            let n = f.read(&mut buf)?;
            let s = std::str::from_utf8(&buf[..n])
                .map_err(|_| CasError::InvalidRootName("non-UTF8 root file"))?;
            Ok(Some(Hash256::from_hex(s.trim())?))
        }
        Err(e) if e.kind() == io::ErrorKind::NotFound => Ok(None),
        Err(e) => Err(CasError::Io(e)),
    }
}

fn collect_roots_in_dir(dir: &Path, out: &mut Vec<Hash256>) {
    let Ok(rd) = fs::read_dir(dir) else {
        return;
    };
    for ent in rd.flatten() {
        let p = ent.path();
        if p.is_dir() {
            collect_roots_in_dir(&p, out);
        } else if let Ok(Some(h)) = read_root_nofollow(&p) {
            out.push(h);
        }
    }
}

fn is_tmp_file_from_dead_pid(path: &Path) -> bool {
    let Some(name) = path.file_name().and_then(|s| s.to_str()) else {
        return true;
    };
    // Staging names follow `<prefix>-<pid>-<seq>.tmp` (e.g. `stage-1234-5.tmp`).
    let parts: Vec<&str> = name.split('-').collect();
    if parts.len() >= 3 {
        if let Ok(pid) = parts[1].parse::<u32>() {
            if pid > 0 && Path::new(&format!("/proc/{pid}")).exists() {
                return false;
            }
        }
    }
    true
}

fn sweep_git_map_dir(
    base: &Path,
    is_tree: bool,
    reachable: &HashSet<(ObjectKind, Hash256)>,
    report: &mut GcReport,
) -> io::Result<()> {
    let Ok(l1) = fs::read_dir(base) else {
        return Ok(());
    };
    for d1 in l1.flatten() {
        let Ok(l2) = fs::read_dir(d1.path()) else {
            continue;
        };
        for d2 in l2.flatten() {
            let Ok(files) = fs::read_dir(d2.path()) else {
                continue;
            };
            for ent in files.flatten() {
                let p = ent.path();
                let keep = match fs::read(&p) {
                    // Must match `merklefs_git::cache::TREE_CACHE_ENTRY_BYTES` (80 bytes).
                    Ok(bytes) if is_tree && bytes.len() == 80 => {
                        let id = Hash256(bytes[0..32].try_into().unwrap());
                        reachable.contains(&(ObjectKind::DirShard, id))
                    }
                    Ok(bytes) if !is_tree && bytes.len() == 41 => {
                        let kind = match bytes[0] {
                            1 => Some(ObjectKind::Blob),
                            2 => Some(ObjectKind::ExtentShard),
                            _ => None,
                        };
                        kind.is_some_and(|k| {
                            let id = Hash256(bytes[1..33].try_into().unwrap());
                            reachable.contains(&(k, id))
                        })
                    }
                    _ => false,
                };
                if keep {
                    report.kept_objects += 1;
                } else {
                    let sz = ent.metadata().map(|m| m.len()).unwrap_or(0);
                    if fs::remove_file(&p).is_ok() {
                        report.evicted_objects += 1;
                        report.reclaimed_bytes += sz;
                    }
                }
            }
        }
    }
    Ok(())
}

fn sweep_subdir(
    base: &Path,
    kind: ObjectKind,
    reachable: &HashSet<(ObjectKind, Hash256)>,
    report: &mut GcReport,
) -> io::Result<()> {
    let Ok(l1) = fs::read_dir(base) else {
        return Ok(());
    };
    for d1 in l1.flatten() {
        let Ok(l2) = fs::read_dir(d1.path()) else {
            continue;
        };
        for d2 in l2.flatten() {
            let Ok(files) = fs::read_dir(d2.path()) else {
                continue;
            };
            for ent in files.flatten() {
                let path = ent.path();
                let Some(stem) = path.file_stem().and_then(|s| s.to_str()) else {
                    continue;
                };
                let Ok(id) = Hash256::from_hex(stem) else {
                    continue;
                };
                if reachable.contains(&(kind, id)) {
                    report.kept_objects += 1;
                } else {
                    let sz = ent.metadata().map(|m| m.len()).unwrap_or(0);
                    if fs::remove_file(&path).is_ok() {
                        report.evicted_objects += 1;
                        report.reclaimed_bytes += sz;
                    }
                }
            }
        }
    }
    Ok(())
}

impl ShardLoader for CasStore {
    fn get_shard(&self, id: Hash256) -> Result<Arc<ValidatedShard>, FormatError> {
        self.ensure_dir_shard(id).map_err(|e| match e {
            CasError::Format(fe) => fe,
            _ => FormatError::MissingShard(id),
        })
    }
}

impl ShardSink for CasStore {
    fn put_shard(&self, id: Hash256, bytes: Vec<u8>) -> Result<(), FormatError> {
        let validated = Arc::new(ValidatedShard::parse(Arc::from(bytes), Some(id))?);
        self.write_and_publish_bytes(ObjectKind::DirShard, id, validated.as_bytes(), true)
            .map_err(|_| FormatError::MissingShard(id))?;
        self.shard_cache.put_dir(validated);
        Ok(())
    }
}

/// Safe background prehydrator warming the shared CAS + shard cache without touching any mount.
pub struct Prehydrator {
    tx: Option<mpsc::SyncSender<(Hash256, usize)>>,
    workers: Vec<thread::JoinHandle<()>>,
}

impl Prehydrator {
    pub fn start(cas: Arc<CasStore>, num_workers: usize) -> Self {
        let (tx, rx) = mpsc::sync_channel::<(Hash256, usize)>(256);
        let shared_rx = Arc::new(Mutex::new(rx));
        let mut workers = Vec::with_capacity(num_workers.max(1));

        for idx in 0..num_workers.max(1) {
            let cas = Arc::clone(&cas);
            let rx = Arc::clone(&shared_rx);
            workers.push(
                thread::Builder::new()
                    .name(format!("merklefs-prehyd-{idx}"))
                    .spawn(move || loop {
                        let job = { rx.lock().recv() };
                        let Ok((root_id, max_depth)) = job else {
                            break;
                        };
                        let _ = prehydrate_tree(&cas, root_id, max_depth);
                    })
                    .expect("spawn prehydrator worker"),
            );
        }

        Self {
            tx: Some(tx),
            workers,
        }
    }

    pub fn enqueue(&self, shard_id: Hash256, max_depth: usize) -> bool {
        if let Some(ref tx) = self.tx {
            tx.try_send((shard_id, max_depth)).is_ok()
        } else {
            false
        }
    }
}

impl Drop for Prehydrator {
    fn drop(&mut self) {
        self.tx.take();
        for w in self.workers.drain(..) {
            let _ = w.join();
        }
    }
}

fn prehydrate_tree(cas: &CasStore, root_id: Hash256, max_depth: usize) -> Result<(), CasError> {
    let mut cursor = ProllyCursor::new(root_id, cas)?;
    while let Some((leaf, idx)) = cursor.next_entry(cas)? {
        let e = leaf.entry(idx);
        match e.kind {
            EntryKind::Dir if max_depth > 0 => {
                let _ = prehydrate_tree(cas, e.target_id, max_depth - 1);
            }
            EntryKind::File if (e.flags & (ENTRY_FLAG_INLINE | ENTRY_FLAG_CHUNKED)) == 0 => {
                if let Ok(fd) = cas.ensure_blob(e.target_id) {
                    #[cfg(target_os = "linux")]
                    unsafe {
                        libc::posix_fadvise(
                            fd.as_raw_fd(),
                            0,
                            fd.size() as libc::off_t,
                            libc::POSIX_FADV_WILLNEED,
                        );
                    }
                }
            }
            _ => {}
        }
    }
    Ok(())
}
