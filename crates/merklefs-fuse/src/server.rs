//! Linux FUSE low-level server connecting `libfuse 3.18+` (`io_uring` + `FUSE_PASSTHROUGH`)
//! to `merklefs_fs::MountInstance`, with a dedicated non-blocking off-thread invalidation worker.

use std::collections::HashMap;
use std::ffi::{c_void, CStr, CString};
use std::os::raw::{c_char, c_int};
use std::os::unix::fs::MetadataExt;
use std::panic::{catch_unwind, AssertUnwindSafe};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};
use std::sync::{mpsc, Arc};
use std::thread;
use std::time::Duration;

use merklefs_delta::{validate_mount_id, InodeAttrs, InodeId};
use merklefs_fs::{DirHandle, MountInstance, OpenFileBacking};
use merklefs_format::EntryKind;
use parking_lot::Mutex;
use thiserror::Error;

use crate::backing::{BackingIdTable, HandleMode};
use crate::ffi::{self, FuseReq, FuseSessionRaw, MkCallbacks, MkSessionRaw, MkStat};

/// Default threshold above which read-only CAS blobs use `FUSE_PASSTHROUGH` (Phase 0 finding).
pub const DEFAULT_PASSTHROUGH_MIN_BYTES: u64 = 16 * 1024;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum FuseTransportMode {
    /// FUSE-over-io_uring (replies inline on per-CPU ring threads; UAF-safe on libfuse 3.18.3).
    IoUring,
    /// Classic `/dev/fuse` with off-ring `AsyncFaultPool` for high-latency remote CAS backends.
    ClassicAsync,
}

#[derive(Debug, Error)]
pub enum FuseError {
    #[error("invalid mountpoint path")]
    InvalidPath,
    #[error("invalid mount_id: {0}")]
    InvalidMountId(&'static str),
    #[error("failed to create libfuse session")]
    SessionCreateFailed,
    #[error("failed to mount FUSE filesystem at {0}")]
    MountFailed(PathBuf),
}

/// Build the `-o` FUSE mount option string after strictly validating `mount_id`
/// so caller-controlled IDs can never inject extra FUSE options (e.g. `x,allow_other`).
pub fn build_fuse_mount_options(
    mount_id: &str,
    read_only: bool,
    use_io_uring: bool,
    io_uring_q_depth: u32,
) -> Result<String, FuseError> {
    validate_mount_id(mount_id).map_err(FuseError::InvalidMountId)?;

    let mut opt_parts = vec![
        format!("fsname=merklefs:{mount_id}"),
        "default_permissions".to_string(),
    ];
    if read_only {
        opt_parts.push("ro".to_string());
    }
    if use_io_uring {
        opt_parts.push("io_uring".to_string());
        opt_parts.push(format!("io_uring_q_depth={io_uring_q_depth}"));
    }

    let joined = opt_parts.join(",");
    let expected_parts = 2 + usize::from(read_only) + if use_io_uring { 2 } else { 0 };
    if joined.split(',').count() != expected_parts {
        return Err(FuseError::InvalidMountId(
            "mount_id injected unexpected FUSE mount option",
        ));
    }
    Ok(joined)
}

#[derive(Debug, Clone)]
pub struct FuseMountOptions {
    pub transport: FuseTransportMode,
    pub io_uring_q_depth: u32,
    pub enable_passthrough: bool,
    pub strict_posix: bool,
    pub passthrough_min_bytes: u64,
    pub max_cached_backings: usize,
    pub num_threads: usize,
    pub async_workers: usize,
}

impl Default for FuseMountOptions {
    fn default() -> Self {
        Self {
            transport: FuseTransportMode::IoUring,
            io_uring_q_depth: 64,
            enable_passthrough: true,
            strict_posix: false,
            passthrough_min_bytes: DEFAULT_PASSTHROUGH_MIN_BYTES,
            max_cached_backings: 4096,
            num_threads: 0,
            async_workers: 16,
        }
    }
}

enum InvalMsg {
    Entry {
        parent: InodeId,
        name: Vec<u8>,
        ack: Option<mpsc::SyncSender<()>>,
    },
    EntryAndParent {
        parent: InodeId,
        name: Vec<u8>,
        ack: Option<mpsc::SyncSender<()>>,
    },
    Inode {
        ino: InodeId,
        off: i64,
        len: i64,
    },
}

trait ReqGuard {
    fn raw(&self) -> FuseReq;
    fn take(&mut self) -> FuseReq;
}

/// RAII guard guaranteeing every synchronous FUSE callback receives at most one terminal reply,
/// and replies `EIO` if the callback panics before sending a reply.
struct CallbackReq {
    req: Option<FuseReq>,
    reply_err_fn: unsafe extern "C" fn(FuseReq, c_int) -> c_int,
}

impl CallbackReq {
    fn new(req: FuseReq) -> Self {
        Self {
            req: Some(req),
            reply_err_fn: ffi::mk_reply_err,
        }
    }

    #[cfg(test)]
    fn with_reply_err(
        req: FuseReq,
        reply_err_fn: unsafe extern "C" fn(FuseReq, c_int) -> c_int,
    ) -> Self {
        Self {
            req: Some(req),
            reply_err_fn,
        }
    }
}

impl ReqGuard for CallbackReq {
    fn raw(&self) -> FuseReq {
        self.req.expect("CallbackReq already replied")
    }

    fn take(&mut self) -> FuseReq {
        self.req.take().expect("CallbackReq already replied")
    }
}

impl Drop for CallbackReq {
    fn drop(&mut self) {
        if let Some(req) = self.req.take() {
            unsafe {
                (self.reply_err_fn)(req, libc::EIO);
            }
        }
    }
}

fn with_req_guard(req: FuseReq, f: impl FnOnce(&mut CallbackReq)) {
    let mut guard = CallbackReq::new(req);
    let _ = catch_unwind(AssertUnwindSafe(|| {
        f(&mut guard);
    }));
}

/// RAII guard guaranteeing every off-ring `FuseReq` receives exactly one terminal reply,
/// even if a worker panics (`Drop` replies `EIO`).
struct PendingReq {
    req: Option<FuseReq>,
    inflight: Arc<AtomicUsize>,
    reply_err_fn: unsafe extern "C" fn(FuseReq, c_int) -> c_int,
}

unsafe impl Send for PendingReq {}

impl PendingReq {
    fn new(req: FuseReq, inflight: Arc<AtomicUsize>) -> Self {
        inflight.fetch_add(1, Ordering::AcqRel);
        Self {
            req: Some(req),
            inflight,
            reply_err_fn: ffi::mk_reply_err,
        }
    }

    #[cfg(test)]
    fn with_reply_err(
        req: FuseReq,
        inflight: Arc<AtomicUsize>,
        reply_err_fn: unsafe extern "C" fn(FuseReq, c_int) -> c_int,
    ) -> Self {
        inflight.fetch_add(1, Ordering::AcqRel);
        Self {
            req: Some(req),
            inflight,
            reply_err_fn,
        }
    }
}

impl ReqGuard for PendingReq {
    fn raw(&self) -> FuseReq {
        self.req.expect("PendingReq already replied")
    }

    fn take(&mut self) -> FuseReq {
        self.req.take().expect("PendingReq already replied")
    }
}

impl Drop for PendingReq {
    fn drop(&mut self) {
        if let Some(req) = self.req.take() {
            unsafe {
                (self.reply_err_fn)(req, libc::EIO);
            }
        }
        self.inflight.fetch_sub(1, Ordering::AcqRel);
    }
}

enum AsyncJob {
    Lookup {
        req: PendingReq,
        parent: u64,
        name: Vec<u8>,
    },
    Open {
        req: PendingReq,
        ino: u64,
        flags: c_int,
    },
    Read {
        req: PendingReq,
        ino: u64,
        size: usize,
        off: i64,
    },
    Write {
        req: PendingReq,
        ino: u64,
        data: Vec<u8>,
        off: i64,
    },
    Opendir {
        req: PendingReq,
        ino: u64,
    },
}

struct AsyncFaultPool {
    tx: Mutex<Option<mpsc::SyncSender<AsyncJob>>>,
    workers: Mutex<Vec<thread::JoinHandle<()>>>,
    inflight: Arc<AtomicUsize>,
}

impl AsyncFaultPool {
    fn start(num_workers: usize, state: Arc<FuseServerState>) -> Arc<Self> {
        let (tx, rx) = mpsc::sync_channel::<AsyncJob>(4096);
        let shared_rx = Arc::new(Mutex::new(rx));
        let inflight = Arc::new(AtomicUsize::new(0));
        let mut workers = Vec::with_capacity(num_workers.max(4));

        for idx in 0..num_workers.max(4) {
            let rx_c = Arc::clone(&shared_rx);
            let st_c = Arc::clone(&state);
            workers.push(
                thread::Builder::new()
                    .name(format!("merklefs-fault-{idx}"))
                    .spawn(move || loop {
                        let job = { rx_c.lock().recv() };
                        let Ok(job) = job else {
                            break;
                        };
                        let _ = catch_unwind(AssertUnwindSafe(|| {
                            execute_async_job(&st_c, job);
                        }));
                    })
                    .expect("spawn async fault worker"),
            );
        }

        Arc::new(Self {
            tx: Mutex::new(Some(tx)),
            workers: Mutex::new(workers),
            inflight,
        })
    }

    fn try_submit(&self, job: AsyncJob) -> Result<(), AsyncJob> {
        let guard = self.tx.lock();
        if let Some(ref tx) = *guard {
            tx.try_send(job).map_err(|e| match e {
                mpsc::TrySendError::Full(j) | mpsc::TrySendError::Disconnected(j) => j,
            })
        } else {
            Err(job)
        }
    }

    fn shutdown_and_join(&self) {
        self.tx.lock().take();
        let handles: Vec<_> = self.workers.lock().drain(..).collect();
        for h in handles {
            let _ = h.join();
        }
    }
}

struct OpenHandleEntry {
    ino: InodeId,
    mode: HandleMode,
}

struct FuseServerState {
    mount: Arc<MountInstance>,
    opts: FuseMountOptions,
    uid: u32,
    gid: u32,
    passthrough_negotiated: AtomicBool,
    shutting_down: AtomicBool,
    backings: BackingIdTable,
    open_files: Mutex<HashMap<u64, OpenHandleEntry>>,
    open_dirs: Mutex<HashMap<u64, DirHandle>>,
    next_fh: AtomicU64,
    async_pool: Mutex<Option<Arc<AsyncFaultPool>>>,
    inval_tx: Mutex<Option<mpsc::Sender<InvalMsg>>>,
}

impl FuseServerState {
    fn to_mk_stat(&self, ino: InodeId, attrs: InodeAttrs) -> MkStat {
        let ftype = match attrs.kind {
            EntryKind::Dir => libc::S_IFDIR,
            EntryKind::Symlink => libc::S_IFLNK,
            EntryKind::File | EntryKind::RadixChild => libc::S_IFREG,
        };
        MkStat {
            ino,
            size: attrs.size,
            mtime_ns: attrs.mtime_ns,
            mode: ftype | (attrs.mode & 0o7777),
            nlink: attrs.nlink,
            uid: self.uid,
            gid: self.gid,
        }
    }

    /// Atomic inode-aware `attr_timeout`: 60s for `--ro` OR unmodified immutable `BaseFile`s on `--rw`,
    /// 0s for dirty files, chunked files, and mutable directories.
    fn attr_timeout_for(&self, is_immutable_base_file: bool) -> f64 {
        if self.mount.read_only() || is_immutable_base_file {
            60.0
        } else {
            0.0
        }
    }

    fn entry_timeout(&self) -> f64 {
        if self.mount.read_only() {
            60.0
        } else {
            1.0
        }
    }

    fn enqueue_inval_inode(&self, ino: InodeId) {
        if let Some(ref tx) = *self.inval_tx.lock() {
            let _ = tx.send(InvalMsg::Inode {
                ino,
                off: 0,
                len: -1, // Invalidate both attributes AND page cache
            });
        }
    }

    fn async_pool(&self) -> Option<Arc<AsyncFaultPool>> {
        self.async_pool.lock().clone()
    }
}

fn reply_open_with_backing(
    st: &FuseServerState,
    req: &mut impl ReqGuard,
    ino: u64,
    writable: bool,
    truncate: bool,
    backing: OpenFileBacking,
) {
    let pt_ok = st.passthrough_negotiated.load(Ordering::Acquire);
    let decision = match backing {
        OpenFileBacking::CasBlob {
            cas_fd,
            content_id,
            size,
        } if pt_ok && !writable && size > st.opts.passthrough_min_bytes => unsafe {
            st.backings
                .open_ro_passthrough(req.raw(), ino, content_id, cas_fd)
        },
        OpenFileBacking::DirtyScratch { .. } => {
            if writable || truncate {
                st.enqueue_inval_inode(ino);
            }
            unsafe { st.backings.open_daemon(req.raw(), ino, true) }
        }
        OpenFileBacking::Inline { .. }
        | OpenFileBacking::CasBlob { .. }
        | OpenFileBacking::Chunked => unsafe { st.backings.open_daemon(req.raw(), ino, writable) },
    };

    let fh = st.next_fh.fetch_add(1, Ordering::Relaxed);
    st.open_files.lock().insert(
        fh,
        OpenHandleEntry {
            ino,
            mode: decision.mode,
        },
    );

    // Note: `mk_reply_open` consumes `req` even on non-zero return; never pass `req` back to
    // `mk_passthrough_close` after this point. Use `on_release_deferred` to avoid leaking
    // `open_count` and queue any invalidated backing_id for close on the next FUSE request.
    let rc = unsafe {
        ffi::mk_reply_open(
            req.take(),
            fh,
            decision.backing_id,
            if decision.direct_io { 1 } else { 0 },
        )
    };
    if rc != 0 {
        if let Some(ent) = st.open_files.lock().remove(&fh) {
            st.backings.on_release_deferred(ent.ino, ent.mode);
            st.mount.release_handle(ent.ino);
        }
    }
}

fn execute_async_job(st: &FuseServerState, job: AsyncJob) {
    match job {
        AsyncJob::Lookup {
            mut req,
            parent,
            name,
        } => match st.mount.lookup_with_cacheability(parent, &name) {
            Ok((ino, attrs, imm)) => {
                st.mount.inc_lookup(ino);
                let mk_st = st.to_mk_stat(ino, attrs);
                let entry_to = st.entry_timeout();
                let attr_to = st.attr_timeout_for(imm);
                unsafe {
                    ffi::mk_reply_entry(req.take(), &mk_st, entry_to, attr_to);
                }
            }
            Err(e) => {
                let errno = e.to_errno();
                unsafe {
                    ffi::mk_reply_err(req.take(), errno);
                }
            }
        },
        AsyncJob::Open {
            mut req,
            ino,
            flags,
        } => {
            let acc = flags & libc::O_ACCMODE;
            let writable = acc == libc::O_WRONLY || acc == libc::O_RDWR;
            let truncate = (flags & libc::O_TRUNC) != 0;
            match st.mount.open_handle(ino, writable, truncate) {
                Ok(backing) => {
                    reply_open_with_backing(st, &mut req, ino, writable, truncate, backing)
                }
                Err(e) => {
                    let errno = e.to_errno();
                    unsafe {
                        ffi::mk_reply_err(req.take(), errno);
                    }
                }
            }
        }
        AsyncJob::Read {
            mut req,
            ino,
            size,
            off,
        } => match st.mount.read(ino, off.max(0) as u64, size) {
            Ok(buf) => unsafe {
                ffi::mk_reply_buf(req.take(), buf.as_ptr(), buf.len());
            },
            Err(e) => {
                let errno = e.to_errno();
                unsafe {
                    ffi::mk_reply_err(req.take(), errno);
                }
            }
        },
        AsyncJob::Write {
            mut req,
            ino,
            data,
            off,
        } => match st.mount.write(ino, off.max(0) as u64, &data) {
            Ok(n) => unsafe {
                ffi::mk_reply_write(req.take(), n);
            },
            Err(e) => {
                let errno = e.to_errno();
                unsafe {
                    ffi::mk_reply_err(req.take(), errno);
                }
            }
        },
        AsyncJob::Opendir { mut req, ino } => match st.mount.opendir(ino) {
            Ok(dh) => {
                let fh = st.next_fh.fetch_add(1, Ordering::Relaxed);
                st.open_dirs.lock().insert(fh, dh);
                let rc = unsafe { ffi::mk_reply_open(req.take(), fh, 0, 0) };
                if rc != 0 {
                    st.open_dirs.lock().remove(&fh);
                }
            }
            Err(e) => {
                let errno = e.to_errno();
                unsafe {
                    ffi::mk_reply_err(req.take(), errno);
                }
            }
        },
    }
}

// --- Extern "C" low-level FUSE callbacks ---

unsafe fn state_from_ctx<'a>(ctx: *mut c_void) -> &'a FuseServerState {
    &*(ctx as *const FuseServerState)
}

extern "C" fn cb_init(ctx: *mut c_void, pt_enabled: c_int) {
    let _ = catch_unwind(AssertUnwindSafe(|| {
        let st = unsafe { state_from_ctx(ctx) };
        let active = pt_enabled != 0 && st.opts.enable_passthrough && !st.opts.strict_posix;
        st.passthrough_negotiated.store(active, Ordering::Release);
    }));
}

extern "C" fn cb_lookup(ctx: *mut c_void, req: FuseReq, parent: u64, name: *const c_char) {
    with_req_guard(req, |req| {
        let st = unsafe { state_from_ctx(ctx) };
        if st.shutting_down.load(Ordering::Acquire) {
            unsafe { ffi::mk_reply_err(req.take(), libc::EIO) };
            return;
        }
        let name_bytes = unsafe { CStr::from_ptr(name).to_bytes() };

        if let Some(pool) = st.async_pool() {
            match st.mount.try_lookup_local_only(parent, name_bytes) {
                Ok(Some((ino, attrs, imm))) => {
                    st.mount.inc_lookup(ino);
                    let mk_st = st.to_mk_stat(ino, attrs);
                    let entry_to = st.entry_timeout();
                    let attr_to = st.attr_timeout_for(imm);
                    unsafe {
                        ffi::mk_reply_entry(req.take(), &mk_st, entry_to, attr_to);
                    }
                }
                Ok(None) => {
                    let job = AsyncJob::Lookup {
                        req: PendingReq::new(req.take(), Arc::clone(&pool.inflight)),
                        parent,
                        name: name_bytes.to_vec(),
                    };
                    if let Err(AsyncJob::Lookup { mut req, .. }) = pool.try_submit(job) {
                        unsafe { ffi::mk_reply_err(req.take(), libc::ENOMEM) };
                    }
                }
                Err(e) => {
                    let errno = e.to_errno();
                    unsafe {
                        ffi::mk_reply_err(req.take(), errno);
                    }
                }
            }
            return;
        }

        match st.mount.lookup_with_cacheability(parent, name_bytes) {
            Ok((ino, attrs, imm)) => {
                st.mount.inc_lookup(ino);
                let mk_st = st.to_mk_stat(ino, attrs);
                let entry_to = st.entry_timeout();
                let attr_to = st.attr_timeout_for(imm);
                unsafe {
                    ffi::mk_reply_entry(req.take(), &mk_st, entry_to, attr_to);
                }
            }
            Err(e) => {
                let errno = e.to_errno();
                unsafe {
                    ffi::mk_reply_err(req.take(), errno);
                }
            }
        }
    });
}

extern "C" fn cb_forget(ctx: *mut c_void, req: FuseReq, ino: u64, nlookup: u64) {
    let _ = catch_unwind(AssertUnwindSafe(|| {
        let st = unsafe { state_from_ctx(ctx) };
        unsafe {
            st.backings.on_forget(req, ino);
        }
        st.mount.forget(ino, nlookup);
    }));
    unsafe {
        ffi::mk_reply_none(req);
    }
}

extern "C" fn cb_getattr(ctx: *mut c_void, req: FuseReq, ino: u64) {
    with_req_guard(req, |req| {
        let st = unsafe { state_from_ctx(ctx) };
        match st.mount.getattr_with_cacheability(ino) {
            Ok((attrs, imm)) => {
                let mk_st = st.to_mk_stat(ino, attrs);
                let attr_to = st.attr_timeout_for(imm);
                unsafe {
                    ffi::mk_reply_attr(req.take(), &mk_st, attr_to);
                }
            }
            Err(e) => {
                let errno = e.to_errno();
                unsafe {
                    ffi::mk_reply_err(req.take(), errno);
                }
            }
        }
    });
}

extern "C" fn cb_setattr(
    ctx: *mut c_void,
    req: FuseReq,
    ino: u64,
    valid: c_int,
    mode: u32,
    size: u64,
    mtime_ns: i64,
    mtime_now: c_int,
) {
    with_req_guard(req, |req| {
        let st = unsafe { state_from_ctx(ctx) };
        let m = if (valid & 1) != 0 { Some(mode) } else { None };
        let s = if (valid & 2) != 0 { Some(size) } else { None };
        let mt = if (valid & 4) != 0 {
            Some(if mtime_now != 0 {
                InodeAttrs::now_ns()
            } else {
                mtime_ns
            })
        } else {
            None
        };
        match st.mount.setattr(ino, m, s, mt) {
            Ok(attrs) => {
                if s.is_some() {
                    // Truncate replaced or shrunk the file backing; invalidate cached passthrough
                    // backing_id immediately so subsequent opens cannot serve stale pre-truncate data.
                    unsafe {
                        st.backings.invalidate_inode(req.raw(), ino);
                    }
                    st.enqueue_inval_inode(ino);
                }
                let mk_st = st.to_mk_stat(ino, attrs);
                unsafe {
                    ffi::mk_reply_attr(req.take(), &mk_st, 0.0);
                }
            }
            Err(e) => {
                let errno = e.to_errno();
                unsafe {
                    ffi::mk_reply_err(req.take(), errno);
                }
            }
        }
    });
}

extern "C" fn cb_readlink(ctx: *mut c_void, req: FuseReq, ino: u64) {
    with_req_guard(req, |req| {
        let st = unsafe { state_from_ctx(ctx) };
        match st.mount.readlink(ino) {
            Ok(target) => match CString::new(target) {
                Ok(cs) => unsafe {
                    ffi::mk_reply_readlink(req.take(), cs.as_ptr());
                },
                Err(_) => unsafe {
                    ffi::mk_reply_err(req.take(), libc::EIO);
                },
            },
            Err(e) => {
                let errno = e.to_errno();
                unsafe {
                    ffi::mk_reply_err(req.take(), errno);
                }
            }
        }
    });
}

extern "C" fn cb_mkdir(
    ctx: *mut c_void,
    req: FuseReq,
    parent: u64,
    name: *const c_char,
    mode: u32,
) {
    with_req_guard(req, |req| {
        let st = unsafe { state_from_ctx(ctx) };
        let name_bytes = unsafe { CStr::from_ptr(name).to_bytes() };
        match st.mount.mkdir(parent, name_bytes, mode) {
            Ok((ino, attrs)) => {
                st.mount.inc_lookup(ino);
                let mk_st = st.to_mk_stat(ino, attrs);
                let entry_to = st.entry_timeout();
                unsafe {
                    ffi::mk_reply_entry(req.take(), &mk_st, entry_to, 0.0);
                }
            }
            Err(e) => {
                let errno = e.to_errno();
                unsafe {
                    ffi::mk_reply_err(req.take(), errno);
                }
            }
        }
    });
}

extern "C" fn cb_unlink(ctx: *mut c_void, req: FuseReq, parent: u64, name: *const c_char) {
    with_req_guard(req, |req| {
        let st = unsafe { state_from_ctx(ctx) };
        let name_bytes = unsafe { CStr::from_ptr(name).to_bytes() };
        match st.mount.unlink(parent, name_bytes) {
            Ok(()) => unsafe {
                ffi::mk_reply_err(req.take(), 0);
            },
            Err(e) => {
                let errno = e.to_errno();
                unsafe {
                    ffi::mk_reply_err(req.take(), errno);
                }
            }
        }
    });
}

extern "C" fn cb_rmdir(ctx: *mut c_void, req: FuseReq, parent: u64, name: *const c_char) {
    with_req_guard(req, |req| {
        let st = unsafe { state_from_ctx(ctx) };
        let name_bytes = unsafe { CStr::from_ptr(name).to_bytes() };
        match st.mount.rmdir(parent, name_bytes) {
            Ok(()) => unsafe {
                ffi::mk_reply_err(req.take(), 0);
            },
            Err(e) => {
                let errno = e.to_errno();
                unsafe {
                    ffi::mk_reply_err(req.take(), errno);
                }
            }
        }
    });
}

extern "C" fn cb_symlink(
    ctx: *mut c_void,
    req: FuseReq,
    link: *const c_char,
    parent: u64,
    name: *const c_char,
) {
    with_req_guard(req, |req| {
        let st = unsafe { state_from_ctx(ctx) };
        let target_bytes = unsafe { CStr::from_ptr(link).to_bytes() };
        let name_bytes = unsafe { CStr::from_ptr(name).to_bytes() };
        match st.mount.symlink(parent, name_bytes, target_bytes) {
            Ok((ino, attrs)) => {
                st.mount.inc_lookup(ino);
                let mk_st = st.to_mk_stat(ino, attrs);
                let entry_to = st.entry_timeout();
                unsafe {
                    ffi::mk_reply_entry(req.take(), &mk_st, entry_to, 0.0);
                }
            }
            Err(e) => {
                let errno = e.to_errno();
                unsafe {
                    ffi::mk_reply_err(req.take(), errno);
                }
            }
        }
    });
}

extern "C" fn cb_rename(
    ctx: *mut c_void,
    req: FuseReq,
    parent: u64,
    name: *const c_char,
    newparent: u64,
    newname: *const c_char,
    flags: u32,
) {
    with_req_guard(req, |req| {
        if flags != 0 {
            unsafe {
                ffi::mk_reply_err(req.take(), libc::EINVAL);
            }
            return;
        }
        let st = unsafe { state_from_ctx(ctx) };
        let old_n = unsafe { CStr::from_ptr(name).to_bytes() };
        let new_n = unsafe { CStr::from_ptr(newname).to_bytes() };
        match st.mount.rename(parent, old_n, newparent, new_n) {
            Ok(()) => unsafe {
                ffi::mk_reply_err(req.take(), 0);
            },
            Err(e) => {
                let errno = e.to_errno();
                unsafe {
                    ffi::mk_reply_err(req.take(), errno);
                }
            }
        }
    });
}

extern "C" fn cb_open(ctx: *mut c_void, req: FuseReq, ino: u64, flags: c_int) {
    with_req_guard(req, |req| {
        let st = unsafe { state_from_ctx(ctx) };
        if st.shutting_down.load(Ordering::Acquire) {
            unsafe { ffi::mk_reply_err(req.take(), libc::EIO) };
            return;
        }
        let acc = flags & libc::O_ACCMODE;
        let writable = acc == libc::O_WRONLY || acc == libc::O_RDWR;
        let truncate = (flags & libc::O_TRUNC) != 0;

        if let Some(pool) = st.async_pool() {
            match st.mount.try_open_handle_local_only(ino, writable, truncate) {
                Ok(Some(backing)) => {
                    reply_open_with_backing(st, req, ino, writable, truncate, backing);
                }
                Ok(None) => {
                    let job = AsyncJob::Open {
                        req: PendingReq::new(req.take(), Arc::clone(&pool.inflight)),
                        ino,
                        flags,
                    };
                    if let Err(AsyncJob::Open { mut req, .. }) = pool.try_submit(job) {
                        unsafe { ffi::mk_reply_err(req.take(), libc::ENOMEM) };
                    }
                }
                Err(e) => {
                    let errno = e.to_errno();
                    unsafe {
                        ffi::mk_reply_err(req.take(), errno);
                    }
                }
            }
            return;
        }

        match st.mount.open_handle(ino, writable, truncate) {
            Ok(backing) => reply_open_with_backing(st, req, ino, writable, truncate, backing),
            Err(e) => {
                let errno = e.to_errno();
                unsafe {
                    ffi::mk_reply_err(req.take(), errno);
                }
            }
        }
    });
}

extern "C" fn cb_create(
    ctx: *mut c_void,
    req: FuseReq,
    parent: u64,
    name: *const c_char,
    mode: u32,
    _flags: c_int,
) {
    with_req_guard(req, |req| {
        let st = unsafe { state_from_ctx(ctx) };
        let name_bytes = unsafe { CStr::from_ptr(name).to_bytes() };
        let (ino, attrs) = match st.mount.create(parent, name_bytes, mode) {
            Ok(v) => v,
            Err(e) => {
                let errno = e.to_errno();
                unsafe {
                    ffi::mk_reply_err(req.take(), errno);
                }
                return;
            }
        };
        st.mount.inc_lookup(ino);
        if let Err(e) = st.mount.open_handle(ino, true, false) {
            let errno = e.to_errno();
            unsafe {
                ffi::mk_reply_err(req.take(), errno);
            }
            return;
        }

        let decision = unsafe { st.backings.open_daemon(req.raw(), ino, true) };
        let fh = st.next_fh.fetch_add(1, Ordering::Relaxed);
        st.open_files.lock().insert(
            fh,
            OpenHandleEntry {
                ino,
                mode: decision.mode,
            },
        );

        let mk_st = st.to_mk_stat(ino, attrs);
        let entry_to = st.entry_timeout();
        let rc = unsafe {
            ffi::mk_reply_create(
                req.take(),
                &mk_st,
                entry_to,
                0.0,
                fh,
                if decision.direct_io { 1 } else { 0 },
            )
        };
        if rc != 0 {
            if let Some(ent) = st.open_files.lock().remove(&fh) {
                st.backings.on_release_deferred(ent.ino, ent.mode);
                st.mount.release_handle(ent.ino);
            }
        }
    });
}

extern "C" fn cb_read(
    ctx: *mut c_void,
    req: FuseReq,
    ino: u64,
    _fh: u64,
    size: usize,
    off: i64,
) {
    with_req_guard(req, |req| {
        let st = unsafe { state_from_ctx(ctx) };
        if st.shutting_down.load(Ordering::Acquire) {
            unsafe { ffi::mk_reply_err(req.take(), libc::EIO) };
            return;
        }
        if let Some(pool) = st.async_pool() {
            match st.mount.try_read_local_only(ino, off.max(0) as u64, size) {
                Ok(Some(buf)) => unsafe {
                    ffi::mk_reply_buf(req.take(), buf.as_ptr(), buf.len());
                },
                Ok(None) => {
                    let job = AsyncJob::Read {
                        req: PendingReq::new(req.take(), Arc::clone(&pool.inflight)),
                        ino,
                        size,
                        off,
                    };
                    if let Err(AsyncJob::Read { mut req, .. }) = pool.try_submit(job) {
                        unsafe { ffi::mk_reply_err(req.take(), libc::ENOMEM) };
                    }
                }
                Err(e) => {
                    let errno = e.to_errno();
                    unsafe {
                        ffi::mk_reply_err(req.take(), errno);
                    }
                }
            }
            return;
        }

        match st.mount.read(ino, off.max(0) as u64, size) {
            Ok(buf) => unsafe {
                ffi::mk_reply_buf(req.take(), buf.as_ptr(), buf.len());
            },
            Err(e) => {
                let errno = e.to_errno();
                unsafe {
                    ffi::mk_reply_err(req.take(), errno);
                }
            }
        }
    });
}

extern "C" fn cb_write(
    ctx: *mut c_void,
    req: FuseReq,
    ino: u64,
    _fh: u64,
    buf: *const u8,
    size: usize,
    off: i64,
) {
    with_req_guard(req, |req| {
        let st = unsafe { state_from_ctx(ctx) };
        if st.shutting_down.load(Ordering::Acquire) {
            unsafe { ffi::mk_reply_err(req.take(), libc::EIO) };
            return;
        }
        let slice = unsafe { std::slice::from_raw_parts(buf, size) };
        if let Some(pool) = st.async_pool() {
            let job = AsyncJob::Write {
                req: PendingReq::new(req.take(), Arc::clone(&pool.inflight)),
                ino,
                data: slice.to_vec(),
                off,
            };
            if let Err(AsyncJob::Write { mut req, .. }) = pool.try_submit(job) {
                unsafe { ffi::mk_reply_err(req.take(), libc::ENOMEM) };
            }
            return;
        }
        match st.mount.write(ino, off.max(0) as u64, slice) {
            Ok(n) => unsafe {
                ffi::mk_reply_write(req.take(), n);
            },
            Err(e) => {
                let errno = e.to_errno();
                unsafe {
                    ffi::mk_reply_err(req.take(), errno);
                }
            }
        }
    });
}

extern "C" fn cb_release(ctx: *mut c_void, req: FuseReq, ino: u64, fh: u64) {
    with_req_guard(req, |req| {
        let st = unsafe { state_from_ctx(ctx) };
        if let Some(ent) = st.open_files.lock().remove(&fh) {
            unsafe {
                st.backings.on_release(req.raw(), ent.ino, ent.mode);
            }
            st.mount.release_handle(ent.ino);
        } else {
            st.mount.release_handle(ino);
        }
        unsafe {
            ffi::mk_reply_err(req.take(), 0);
        }
    });
}

extern "C" fn cb_fsync(ctx: *mut c_void, req: FuseReq, ino: u64, _fh: u64, datasync: c_int) {
    with_req_guard(req, |req| {
        let st = unsafe { state_from_ctx(ctx) };
        match st.mount.fsync(ino, datasync != 0) {
            Ok(()) => unsafe {
                ffi::mk_reply_err(req.take(), 0);
            },
            Err(e) => {
                let errno = e.to_errno();
                unsafe {
                    ffi::mk_reply_err(req.take(), errno);
                }
            }
        }
    });
}

extern "C" fn cb_opendir(ctx: *mut c_void, req: FuseReq, ino: u64) {
    with_req_guard(req, |req| {
        let st = unsafe { state_from_ctx(ctx) };
        if st.shutting_down.load(Ordering::Acquire) {
            unsafe { ffi::mk_reply_err(req.take(), libc::EIO) };
            return;
        }
        if let Some(pool) = st.async_pool() {
            let job = AsyncJob::Opendir {
                req: PendingReq::new(req.take(), Arc::clone(&pool.inflight)),
                ino,
            };
            if let Err(AsyncJob::Opendir { mut req, .. }) = pool.try_submit(job) {
                unsafe { ffi::mk_reply_err(req.take(), libc::ENOMEM) };
            }
            return;
        }
        match st.mount.opendir(ino) {
            Ok(dh) => {
                let fh = st.next_fh.fetch_add(1, Ordering::Relaxed);
                st.open_dirs.lock().insert(fh, dh);
                let rc = unsafe { ffi::mk_reply_open(req.take(), fh, 0, 0) };
                if rc != 0 {
                    st.open_dirs.lock().remove(&fh);
                }
            }
            Err(e) => {
                let errno = e.to_errno();
                unsafe {
                    ffi::mk_reply_err(req.take(), errno);
                }
            }
        }
    });
}

extern "C" fn cb_readdir(
    ctx: *mut c_void,
    req: FuseReq,
    _ino: u64,
    fh: u64,
    size: usize,
    off: i64,
) {
    with_req_guard(req, |req| {
        let st = unsafe { state_from_ctx(ctx) };
        let dirs = st.open_dirs.lock();
        let Some(dh) = dirs.get(&fh) else {
            unsafe {
                ffi::mk_reply_err(req.take(), libc::EBADF);
            }
            return;
        };

        let mut out = vec![0u8; size];
        let mut written = 0usize;
        let slice = dh.read_from_cookie(off.max(0) as u64, 512);
        for ent in slice {
            let Ok(cname) = CString::new(ent.name.clone()) else {
                continue;
            };
            let mode = match ent.kind {
                EntryKind::Dir => libc::S_IFDIR,
                EntryKind::Symlink => libc::S_IFLNK,
                EntryKind::File | EntryKind::RadixChild => libc::S_IFREG,
            };
            let rem = size - written;
            let needed = unsafe {
                ffi::mk_add_direntry(
                    req.raw(),
                    out.as_mut_ptr().add(written),
                    rem,
                    cname.as_ptr(),
                    ent.ino,
                    mode,
                    ent.cookie as i64,
                )
            };
            if needed > rem {
                break;
            }
            written += needed;
        }
        drop(dirs);
        unsafe {
            ffi::mk_reply_buf(req.take(), out.as_ptr(), written);
        }
    });
}

extern "C" fn cb_releasedir(ctx: *mut c_void, req: FuseReq, _ino: u64, fh: u64) {
    with_req_guard(req, |req| {
        let st = unsafe { state_from_ctx(ctx) };
        st.open_dirs.lock().remove(&fh);
        unsafe {
            ffi::mk_reply_err(req.take(), 0);
        }
    });
}

extern "C" fn cb_statfs(_ctx: *mut c_void, req: FuseReq, _ino: u64) {
    with_req_guard(req, |req| unsafe {
        ffi::mk_reply_statfs(req.take());
    });
}

fn kernel_uring_enabled() -> bool {
    std::fs::read_to_string("/sys/module/fuse/parameters/enable_uring")
        .map(|s| {
            let t = s.trim();
            t == "Y" || t == "y" || t == "1"
        })
        .unwrap_or(false)
}

fn detect_fuse_dev_minor(mountpoint: &Path) -> Option<u32> {
    if let Ok(meta) = std::fs::metadata(mountpoint) {
        let dev = meta.dev();
        if libc::major(dev) == 0 {
            return Some(libc::minor(dev));
        }
    }
    // Fallback: inspect `/proc/self/mountinfo` for the mounted path's `0:<minor>` device ID.
    let target = mountpoint
        .canonicalize()
        .unwrap_or_else(|_| mountpoint.to_path_buf());
    let target_str = target.to_string_lossy();
    if let Ok(info) = std::fs::read_to_string("/proc/self/mountinfo") {
        let mut matched_minor = None;
        for line in info.lines() {
            let mut fields = line.split(' ');
            let _mount_id = fields.next();
            let _parent_id = fields.next();
            let Some(dev_pair) = fields.next() else {
                continue;
            };
            let _root = fields.next();
            let Some(mnt) = fields.next() else {
                continue;
            };
            if mnt == target_str {
                if let Some((maj, min)) = dev_pair.split_once(':') {
                    if maj == "0" {
                        if let Ok(m) = min.parse::<u32>() {
                            matched_minor = Some(m);
                        }
                    }
                }
            }
        }
        return matched_minor;
    }
    None
}

fn abort_fuse_connection(minor: Option<u32>) {
    if let Some(m) = minor {
        let _ = std::fs::write(format!("/sys/fs/fuse/connections/{m}/abort"), b"1");
    }
}

/// Live mounted FUSE filesystem handle. Dropping it drains all async workers, cleanly
/// unmounts, joins all threads, and destroys the libfuse session in UAF-free order.
pub struct FuseMountHandle {
    mountpoint: PathBuf,
    mount: Arc<MountInstance>,
    state: Arc<FuseServerState>,
    session: MkSessionRaw,
    fuse_dev_minor: Option<u32>,
    inval_tx: Option<mpsc::Sender<InvalMsg>>,
    inval_thread: Option<thread::JoinHandle<()>>,
    loop_thread: Option<thread::JoinHandle<()>>,
    loop_done_rx: Option<mpsc::Receiver<()>>,
    _callbacks_box: *mut MkCallbacks,
}

unsafe impl Send for FuseMountHandle {}
unsafe impl Sync for FuseMountHandle {}

impl FuseMountHandle {
    pub fn mountpoint(&self) -> &Path {
        &self.mountpoint
    }

    pub fn mount_instance(&self) -> &Arc<MountInstance> {
        &self.mount
    }

    pub fn passthrough_active(&self) -> bool {
        self.state.passthrough_negotiated.load(Ordering::Acquire)
    }

    pub fn open_stats(&self) -> (u64, u64, usize) {
        self.state.backings.open_counts()
    }

    /// Invalidate cached passthrough backings and kernel inode cache for `inos`
    /// (e.g. after `advance_base` / `snapshot`).
    pub fn invalidate_inodes(&self, inos: &[InodeId]) {
        for &ino in inos {
            self.state.backings.invalidate_inode_deferred(ino);
            self.notify_inval_inode(ino);
        }
    }

    /// Non-blocking off-thread dentry invalidation.
    pub fn notify_inval_entry(&self, parent: InodeId, name: Vec<u8>) {
        if let Some(ref tx) = self.inval_tx {
            let _ = tx.send(InvalMsg::Entry {
                parent,
                name,
                ack: None,
            });
        }
    }

    /// Synchronously wait for off-thread invalidation of BOTH `(parent, name)` and `parent`
    /// attributes (`SWAP_SUBTREE` publication barrier; must NOT be called holding mount locks).
    pub fn notify_inval_entry_and_parent_sync(&self, parent: InodeId, name: Vec<u8>) {
        if let Some(ref tx) = self.inval_tx {
            let (ack_tx, ack_rx) = mpsc::sync_channel(1);
            if tx
                .send(InvalMsg::EntryAndParent {
                    parent,
                    name,
                    ack: Some(ack_tx),
                })
                .is_ok()
            {
                let _ = ack_rx.recv_timeout(Duration::from_secs(2));
            }
        }
    }

    /// Non-blocking off-thread inode invalidation (attrs + cached pages).
    pub fn notify_inval_inode(&self, ino: InodeId) {
        if let Some(ref tx) = self.inval_tx {
            let _ = tx.send(InvalMsg::Inode {
                ino,
                off: 0,
                len: -1,
            });
        }
    }
}

impl Drop for FuseMountHandle {
    fn drop(&mut self) {
        // 0. Detach advance_base invalidation hook before tearing down queues.
        self.mount.set_invalidation_hook(None);
        // 1. Reject new incoming callbacks inline with EIO so async pool stops growing.
        self.state.shutting_down.store(true, Ordering::Release);
        // 2. Drain and join async fault workers WHILE the FUSE session is still live so every
        //    pending `FuseReq` is cleanly replied to (zero UAF!).
        if let Some(pool) = self.state.async_pool.lock().take() {
            pool.shutdown_and_join();
        }
        // 3. Stop off-thread invalidator before unmount/destroy.
        self.state.inval_tx.lock().take();
        self.inval_tx.take();
        if let Some(t) = self.inval_thread.take() {
            let _ = t.join();
        }
        // 4. Unmount WHILE loop thread is still running so kernel `umount` completes cleanly.
        let umount_ok = std::process::Command::new("umount")
            .arg(&self.mountpoint)
            .status()
            .map(|s| s.success())
            .unwrap_or(false);
        if !umount_ok {
            let _ = std::process::Command::new("umount")
                .args(["-l", &self.mountpoint.to_string_lossy()])
                .status();
        }
        // 5. Signal session exit; on lazy unmount, abort the kernel FUSE connection via sysfs so
        //    blocked `/dev/fuse` or `io_uring` readers unblock immediately even if fds/cwds remain.
        unsafe {
            ffi::mk_session_exit(self.session);
        }
        if !umount_ok {
            abort_fuse_connection(self.fuse_dev_minor);
        }

        let loop_exited = match self.loop_done_rx.take() {
            Some(rx) => match rx.recv_timeout(Duration::from_secs(2)) {
                Ok(()) | Err(mpsc::RecvTimeoutError::Disconnected) => true,
                Err(mpsc::RecvTimeoutError::Timeout) => {
                    abort_fuse_connection(self.fuse_dev_minor);
                    matches!(
                        rx.recv_timeout(Duration::from_secs(2)),
                        Ok(()) | Err(mpsc::RecvTimeoutError::Disconnected)
                    )
                }
            },
            None => true,
        };

        if loop_exited {
            if let Some(t) = self.loop_thread.take() {
                let _ = t.join();
            }
            unsafe {
                ffi::mk_session_unmount_and_destroy(self.session);
                drop(Box::from_raw(self._callbacks_box));
            }
        } else {
            // Sysfs abort was unavailable (e.g., unprivileged container without fusectl write
            // access) and loop thread is still blocked in libfuse. Detach without hanging or UAF
            // (loop_thread holds an `Arc<FuseServerState>` guard).
            let _ = self.loop_thread.take();
        }
    }
}

/// Mount `mount` at `mountpoint` using `libfuse 3.18+` with either `IoUring` or `ClassicAsync`.
pub fn mount_merklefs(
    mount: Arc<MountInstance>,
    mountpoint: impl Into<PathBuf>,
    opts: FuseMountOptions,
) -> Result<FuseMountHandle, FuseError> {
    validate_mount_id(mount.mount_id()).map_err(FuseError::InvalidMountId)?;
    let mountpoint = mountpoint.into();
    let c_mnt = CString::new(mountpoint.to_string_lossy().as_bytes())
        .map_err(|_| FuseError::InvalidPath)?;

    let use_io_uring = opts.transport == FuseTransportMode::IoUring && kernel_uring_enabled();
    let opt_str = build_fuse_mount_options(
        mount.mount_id(),
        mount.read_only(),
        use_io_uring,
        opts.io_uring_q_depth,
    )?;
    let c_opts = CString::new(opt_str).map_err(|_| FuseError::InvalidPath)?;

    let uid = unsafe { libc::geteuid() };
    let gid = unsafe { libc::getegid() };
    let state = Arc::new(FuseServerState {
        mount: Arc::clone(&mount),
        opts: opts.clone(),
        uid,
        gid,
        passthrough_negotiated: AtomicBool::new(false),
        shutting_down: AtomicBool::new(false),
        backings: BackingIdTable::new(opts.max_cached_backings),
        open_files: Mutex::new(HashMap::new()),
        open_dirs: Mutex::new(HashMap::new()),
        next_fh: AtomicU64::new(1),
        async_pool: Mutex::new(None),
        inval_tx: Mutex::new(None),
    });

    if opts.transport == FuseTransportMode::ClassicAsync {
        let pool = AsyncFaultPool::start(opts.async_workers, Arc::clone(&state));
        *state.async_pool.lock() = Some(pool);
    }

    let cb = Box::new(MkCallbacks {
        want_passthrough: if opts.enable_passthrough && !opts.strict_posix {
            1
        } else {
            0
        },
        rust_ctx: Arc::as_ptr(&state) as *mut c_void,
        on_init: Some(cb_init),
        on_lookup: Some(cb_lookup),
        on_forget: Some(cb_forget),
        on_getattr: Some(cb_getattr),
        on_setattr: Some(cb_setattr),
        on_readlink: Some(cb_readlink),
        on_mkdir: Some(cb_mkdir),
        on_unlink: Some(cb_unlink),
        on_rmdir: Some(cb_rmdir),
        on_symlink: Some(cb_symlink),
        on_rename: Some(cb_rename),
        on_open: Some(cb_open),
        on_read: Some(cb_read),
        on_write: Some(cb_write),
        on_release: Some(cb_release),
        on_fsync: Some(cb_fsync),
        on_opendir: Some(cb_opendir),
        on_readdir: Some(cb_readdir),
        on_releasedir: Some(cb_releasedir),
        on_create: Some(cb_create),
        on_statfs: Some(cb_statfs),
        on_unsupported: None,
    });
    let cb_ptr = Box::into_raw(cb);

    let session = unsafe { ffi::mk_session_create(c_opts.as_ptr(), opts.num_threads as c_int, cb_ptr) };
    if session.is_null() {
        if let Some(pool) = state.async_pool.lock().take() {
            pool.shutdown_and_join();
        }
        unsafe { drop(Box::from_raw(cb_ptr)) };
        return Err(FuseError::SessionCreateFailed);
    }

    if unsafe { ffi::mk_session_mount(session, c_mnt.as_ptr()) } != 0 {
        if let Some(pool) = state.async_pool.lock().take() {
            pool.shutdown_and_join();
        }
        unsafe {
            ffi::mk_session_unmount_and_destroy(session);
            drop(Box::from_raw(cb_ptr));
        }
        return Err(FuseError::MountFailed(mountpoint));
    }

    let (inval_tx, inval_rx) = mpsc::channel::<InvalMsg>();
    *state.inval_tx.lock() = Some(inval_tx.clone());
    let raw_se = unsafe { ffi::mk_session_raw(session) } as usize;
    let inval_thread = thread::Builder::new()
        .name(format!("merklefs-inval-{}", mount.mount_id()))
        .spawn(move || {
            let se = raw_se as FuseSessionRaw;
            while let Ok(msg) = inval_rx.recv() {
                match msg {
                    InvalMsg::Entry { parent, name, ack } => {
                        unsafe {
                            ffi::mk_notify_inval_entry(se, parent, name.as_ptr(), name.len());
                        }
                        if let Some(a) = ack {
                            let _ = a.try_send(());
                        }
                    }
                    InvalMsg::EntryAndParent { parent, name, ack } => {
                        unsafe {
                            ffi::mk_notify_inval_entry(se, parent, name.as_ptr(), name.len());
                            ffi::mk_notify_inval_inode(se, parent, 0, -1);
                        }
                        if let Some(a) = ack {
                            let _ = a.try_send(());
                        }
                    }
                    InvalMsg::Inode { ino, off, len } => unsafe {
                        ffi::mk_notify_inval_inode(se, ino, off, len);
                    },
                }
            }
        })
        .expect("spawn invalidation thread");

    let hook_state = Arc::downgrade(&state);
    mount.set_invalidation_hook(Some(Arc::new(move |inos: &[InodeId]| {
        if let Some(st) = hook_state.upgrade() {
            for &ino in inos {
                st.backings.invalidate_inode_deferred(ino);
                st.enqueue_inval_inode(ino);
            }
        }
    })));

    let sess_addr = session as usize;
    let loop_state_guard = Arc::clone(&state);
    let (loop_done_tx, loop_done_rx) = mpsc::sync_channel::<()>(1);
    let loop_thread = thread::Builder::new()
        .name(format!("merklefs-fuse-{}", mount.mount_id()))
        .spawn(move || {
            let _state_guard = loop_state_guard;
            let _done_tx = loop_done_tx;
            let _ = unsafe { ffi::mk_session_loop(sess_addr as MkSessionRaw) };
        })
        .expect("spawn fuse loop thread");

    let fuse_dev_minor = detect_fuse_dev_minor(&mountpoint);

    Ok(FuseMountHandle {
        mountpoint,
        mount,
        state,
        session,
        fuse_dev_minor,
        inval_tx: Some(inval_tx),
        inval_thread: Some(inval_thread),
        loop_thread: Some(loop_thread),
        loop_done_rx: Some(loop_done_rx),
        _callbacks_box: cb_ptr,
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::atomic::AtomicI32;

    struct TestReplySlot {
        last_errno: AtomicI32,
        count: AtomicUsize,
    }

    unsafe extern "C" fn mock_reply_err(req: FuseReq, err: c_int) -> c_int {
        let slot = &*(req as *const TestReplySlot);
        slot.last_errno.store(err, Ordering::SeqCst);
        slot.count.fetch_add(1, Ordering::SeqCst);
        0
    }

    #[test]
    fn pending_req_replies_eio_on_panic_while_armed() {
        let slot = TestReplySlot {
            last_errno: AtomicI32::new(0),
            count: AtomicUsize::new(0),
        };
        let inflight = Arc::new(AtomicUsize::new(0));
        let fake_req = (&slot as *const TestReplySlot) as FuseReq;

        let res = catch_unwind(AssertUnwindSafe(|| {
            let _req = PendingReq::with_reply_err(
                fake_req,
                Arc::clone(&inflight),
                mock_reply_err,
            );
            assert_eq!(inflight.load(Ordering::SeqCst), 1);
            panic!("simulated worker panic before reply");
        }));

        assert!(res.is_err());
        assert_eq!(inflight.load(Ordering::SeqCst), 0);
        assert_eq!(slot.last_errno.load(Ordering::SeqCst), libc::EIO);
        assert_eq!(slot.count.load(Ordering::SeqCst), 1);

        // Taking before drop disarms the guard (no extra EIO reply).
        {
            let mut req = PendingReq::with_reply_err(
                fake_req,
                Arc::clone(&inflight),
                mock_reply_err,
            );
            let _ = req.take();
        }
        assert_eq!(inflight.load(Ordering::SeqCst), 0);
        assert_eq!(slot.count.load(Ordering::SeqCst), 1);
    }

    #[test]
    fn callback_req_replies_eio_on_panic_and_disarms_on_take() {
        let slot = TestReplySlot {
            last_errno: AtomicI32::new(0),
            count: AtomicUsize::new(0),
        };
        let fake_req = (&slot as *const TestReplySlot) as FuseReq;
        let res = catch_unwind(AssertUnwindSafe(|| {
            let _guard = CallbackReq::with_reply_err(fake_req, mock_reply_err);
            panic!("simulated callback panic");
        }));
        assert!(res.is_err());
        assert_eq!(slot.last_errno.load(Ordering::SeqCst), libc::EIO);
        assert_eq!(slot.count.load(Ordering::SeqCst), 1);

        {
            let mut guard = CallbackReq::with_reply_err(fake_req, mock_reply_err);
            let _ = guard.take();
        }
        assert_eq!(slot.count.load(Ordering::SeqCst), 1);
    }

    #[test]
    fn build_fuse_mount_options_rejects_option_injection_and_traversal() {
        for bad in [
            "x,allow_other",
            "x,allow_root",
            "x,suid,dev",
            "",
            ".",
            "..",
            "../escape",
            "/tmp/evil",
            "bad=opt",
            "with space",
            "with\0nul",
            "with\nnewline",
        ] {
            let res = build_fuse_mount_options(bad, false, true, 64);
            assert!(
                matches!(res, Err(FuseError::InvalidMountId(_))),
                "expected InvalidMountId for {bad:?}, got {res:?}"
            );
        }
    }

    #[test]
    fn build_fuse_mount_options_formats_valid_mount_ids() {
        assert_eq!(
            build_fuse_mount_options("sb-a_1", false, false, 64).unwrap(),
            "fsname=merklefs:sb-a_1,default_permissions"
        );
        assert_eq!(
            build_fuse_mount_options("sb-a_1", true, true, 128).unwrap(),
            "fsname=merklefs:sb-a_1,default_permissions,ro,io_uring,io_uring_q_depth=128"
        );
    }
}
