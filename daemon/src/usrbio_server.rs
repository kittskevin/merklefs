//! Out-of-band Mini-USRBIO server:
//! - Accepts client control connections over a Unix domain socket.
//! - Maps each client's shared-memory `Ior` (SPSC ring) and `Iov` (zero-copy data buffer)
//!   passed via `SCM_RIGHTS`.
//! - Spawns a dedicated per-ring worker thread backed by Linux `io_uring` (`IORING_OP_READ`),
//!   issuing batched asynchronous reads straight into `Iov` memory with zero extra copies.

use std::fs::{File, OpenOptions};
use std::io::{self, Read};
use std::os::fd::AsRawFd;
use std::os::unix::fs::OpenOptionsExt;
use std::os::unix::net::{UnixListener, UnixStream};
use std::path::{Component, Path, PathBuf};
use std::sync::atomic::{AtomicBool, AtomicU32, Ordering};
use std::sync::{Arc, RwLock};
use std::thread;
use std::time::Duration;

use io_uring::{opcode, types, IoUring};
use usrbio_proto::ipc::{
    AttachRingReq, AttachRingResp, RegisterFileReq, RegisterFileResp, OP_ATTACH_RING,
    OP_REGISTER_FILE, OP_UNREGISTER_FILE, REG_FLAG_DIRECT,
};
use usrbio_proto::ring::{Cqe, IorRing, Sqe};
use usrbio_proto::shm::{recv_with_fds, ShmRegion};

struct FileTable {
    entries: RwLock<Vec<Option<Arc<File>>>>,
}

impl FileTable {
    fn new() -> Self {
        Self {
            // Reserve slot 0 as invalid.
            entries: RwLock::new(vec![None]),
        }
    }

    fn insert(&self, file: Arc<File>) -> u32 {
        let mut guard = self.entries.write().unwrap();
        let id = guard.len() as u32;
        guard.push(Some(file));
        id
    }

    fn remove(&self, file_id: u32) -> bool {
        let mut guard = self.entries.write().unwrap();
        if let Some(slot) = guard.get_mut(file_id as usize) {
            return slot.take().is_some();
        }
        false
    }

    fn get(&self, file_id: u32) -> Option<Arc<File>> {
        let guard = self.entries.read().unwrap();
        guard.get(file_id as usize).and_then(|o| o.clone())
    }
}

fn sanitize_rel_path(source_root: &Path, rel_path: &str) -> io::Result<PathBuf> {
    let p = Path::new(rel_path);
    if p.is_absolute() {
        return Err(io::Error::new(
            io::ErrorKind::PermissionDenied,
            "absolute paths are not allowed",
        ));
    }
    let mut clean = PathBuf::new();
    for comp in p.components() {
        match comp {
            Component::Normal(c) => clean.push(c),
            Component::CurDir => {}
            _ => {
                return Err(io::Error::new(
                    io::ErrorKind::PermissionDenied,
                    "path traversal rejected",
                ));
            }
        }
    }
    if clean.as_os_str().is_empty() {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            "empty relative path",
        ));
    }
    Ok(source_root.join(clean))
}

pub struct UsrbioServer {
    source_root: PathBuf,
    sock_path: PathBuf,
    files: Arc<FileTable>,
    next_ring_id: Arc<AtomicU32>,
    stop: Arc<AtomicBool>,
}

impl UsrbioServer {
    pub fn new(source_root: PathBuf, sock_path: PathBuf, stop: Arc<AtomicBool>) -> Self {
        Self {
            source_root,
            sock_path,
            files: Arc::new(FileTable::new()),
            next_ring_id: Arc::new(AtomicU32::new(1)),
            stop,
        }
    }

    pub fn serve(&self) -> io::Result<()> {
        if self.sock_path.exists() {
            let _ = std::fs::remove_file(&self.sock_path);
        }
        let listener = UnixListener::bind(&self.sock_path)?;
        listener.set_nonblocking(true)?;

        while !self.stop.load(Ordering::Acquire) {
            match listener.accept() {
                Ok((stream, _addr)) => {
                    let _ = stream.set_nonblocking(false);
                    let source_root = self.source_root.clone();
                    let files = Arc::clone(&self.files);
                    let next_ring_id = Arc::clone(&self.next_ring_id);
                    let stop = Arc::clone(&self.stop);
                    thread::spawn(move || {
                        if let Err(e) =
                            handle_connection(stream, source_root, files, next_ring_id, stop)
                        {
                            if e.kind() != io::ErrorKind::UnexpectedEof {
                                eprintln!("usrbio client connection ended: {e}");
                            }
                        }
                    });
                }
                Err(e) if e.kind() == io::ErrorKind::WouldBlock => {
                    thread::sleep(Duration::from_millis(5));
                }
                Err(e) => return Err(e),
            }
        }
        let _ = std::fs::remove_file(&self.sock_path);
        Ok(())
    }
}

fn handle_connection(
    mut stream: UnixStream,
    source_root: PathBuf,
    files: Arc<FileTable>,
    next_ring_id: Arc<AtomicU32>,
    stop: Arc<AtomicBool>,
) -> io::Result<()> {
    let mut workers: Vec<(Arc<AtomicBool>, thread::JoinHandle<()>)> = Vec::new();
    let mut owned_file_ids: Vec<u32> = Vec::new();

    loop {
        let mut op_buf = [0u8; 4];
        let (n, mut fds) = recv_with_fds(&stream, &mut op_buf, 4)?;
        if n == 0 {
            break;
        }
        if n < 4 {
            stream.read_exact(&mut op_buf[n..4])?;
        }
        let op = u32::from_le_bytes(op_buf);

        match op {
            OP_ATTACH_RING => {
                let mut rest = [0u8; AttachRingReq::WIRE_LEN - 4];
                stream.read_exact(&mut rest)?;
                let mut full = [0u8; AttachRingReq::WIRE_LEN];
                full[0..4].copy_from_slice(&op_buf);
                full[4..].copy_from_slice(&rest);
                let req = AttachRingReq::decode(&full)?;

                if fds.len() < 2 {
                    AttachRingResp {
                        status: -libc::EINVAL,
                        ring_id: 0,
                    }
                    .write_to(&mut stream)?;
                    continue;
                }
                let iov_fd = fds.remove(1);
                let ior_fd = fds.remove(0);

                let ior_shm = match ShmRegion::from_fd(ior_fd, req.ior_size as usize) {
                    Ok(r) => r,
                    Err(e) => {
                        AttachRingResp {
                            status: -e.raw_os_error().unwrap_or(libc::EINVAL),
                            ring_id: 0,
                        }
                        .write_to(&mut stream)?;
                        continue;
                    }
                };
                let iov_shm = match ShmRegion::from_fd(iov_fd, req.iov_size as usize) {
                    Ok(r) => r,
                    Err(e) => {
                        AttachRingResp {
                            status: -e.raw_os_error().unwrap_or(libc::EINVAL),
                            ring_id: 0,
                        }
                        .write_to(&mut stream)?;
                        continue;
                    }
                };
                let ring = match unsafe { IorRing::attach(ior_shm.as_ptr(), ior_shm.len()) } {
                    Ok(r) => r,
                    Err(_) => {
                        AttachRingResp {
                            status: -libc::EINVAL,
                            ring_id: 0,
                        }
                        .write_to(&mut stream)?;
                        continue;
                    }
                };

                let ring_id = next_ring_id.fetch_add(1, Ordering::Relaxed);
                let worker_stop = Arc::new(AtomicBool::new(false));
                let w_stop = Arc::clone(&worker_stop);
                let g_stop = Arc::clone(&stop);
                let w_files = Arc::clone(&files);

                let handle = thread::Builder::new()
                    .name(format!("usrbio-ring-{ring_id}"))
                    .spawn(move || {
                        if let Err(e) =
                            run_ring_worker(ior_shm, iov_shm, ring, w_files, w_stop, g_stop)
                        {
                            eprintln!("usrbio ring worker {ring_id} error: {e}");
                        }
                    })?;
                workers.push((worker_stop, handle));

                AttachRingResp { status: 0, ring_id }.write_to(&mut stream)?;
            }
            OP_REGISTER_FILE => {
                let mut hdr_rest = [0u8; 8];
                stream.read_exact(&mut hdr_rest)?;
                let req = RegisterFileReq::read_body(&mut stream, &hdr_rest)?;
                let resp = match sanitize_rel_path(&source_root, &req.rel_path).and_then(|full| {
                    let mut opts = OpenOptions::new();
                    opts.read(true);
                    if (req.flags & REG_FLAG_DIRECT) != 0 {
                        opts.custom_flags(libc::O_DIRECT);
                    }
                    let f = opts.open(&full)?;
                    let size = f.metadata()?.len();
                    Ok((f, size))
                }) {
                    Ok((file, file_size)) => {
                        let file_id = files.insert(Arc::new(file));
                        owned_file_ids.push(file_id);
                        RegisterFileResp {
                            status: 0,
                            file_id,
                            file_size,
                        }
                    }
                    Err(e) => RegisterFileResp {
                        status: -e.raw_os_error().unwrap_or(libc::ENOENT),
                        file_id: 0,
                        file_size: 0,
                    },
                };
                resp.write_to(&mut stream)?;
            }
            OP_UNREGISTER_FILE => {
                let mut id_buf = [0u8; 4];
                stream.read_exact(&mut id_buf)?;
                let file_id = u32::from_le_bytes(id_buf);
                let status = if files.remove(file_id) {
                    0
                } else {
                    -libc::ENOENT
                };
                AttachRingResp { status, ring_id: 0 }.write_to(&mut stream)?;
            }
            _ => {
                return Err(io::Error::new(
                    io::ErrorKind::InvalidData,
                    format!("unknown USRBIO control op {op}"),
                ));
            }
        }
    }

    // Signal ring workers tied to this control connection to wind down.
    for (w_stop, handle) in workers {
        w_stop.store(true, Ordering::Release);
        let _ = handle.join();
    }
    for id in owned_file_ids {
        files.remove(id);
    }
    Ok(())
}

/// Hot-path data-plane worker: pops SQE batches from shared-memory `Ior`, submits
/// `IORING_OP_READ` straight into `Iov` via a private `io_uring`, and publishes CQEs.
fn run_ring_worker(
    _ior_shm: ShmRegion,
    iov_shm: ShmRegion,
    ring: IorRing,
    files: Arc<FileTable>,
    conn_stop: Arc<AtomicBool>,
    global_stop: Arc<AtomicBool>,
) -> io::Result<()> {
    let uring_entries = ring.capacity().clamp(64, 512);
    let mut uring = IoUring::new(uring_entries)?;

    let iov_ptr = iov_shm.as_ptr();
    let iov_len = iov_shm.len();

    // Thread-local cache of registered files so steady-state reads take zero locks.
    let mut local_files: Vec<Option<Arc<File>>> = Vec::new();
    let mut sqe_batch = [Sqe::default(); 64];
    let mut cqe_batch = [Cqe::default(); 64];
    let mut in_flight: usize = 0;
    let mut idle_spins: u32 = 0;

    while !ring.is_shutdown()
        && !conn_stop.load(Ordering::Acquire)
        && !global_stop.load(Ordering::Acquire)
    {
        // 1. Drain any available SQEs from the shared-memory Ior ring into io_uring SQ.
        let max_pop = (uring_entries as usize)
            .saturating_sub(in_flight)
            .min(sqe_batch.len());

        let mut pushed_to_uring = 0usize;
        let mut immediate_err_count = 0usize;

        if max_pop > 0 {
            let n = ring.pop_sqes(&mut sqe_batch[..max_pop]);
            if n > 0 {
                idle_spins = 0;
                for sqe in &sqe_batch[..n] {
                    let end = (sqe.iov_offset as usize).checked_add(sqe.len as usize);
                    if end.is_none() || end.unwrap() > iov_len {
                        cqe_batch[immediate_err_count] = Cqe {
                            user_data: sqe.user_data,
                            res: -libc::EFAULT,
                            flags: 0,
                        };
                        immediate_err_count += 1;
                        continue;
                    }

                    let fid = sqe.file_id as usize;
                    if fid >= local_files.len() {
                        local_files.resize(fid + 1, None);
                    }
                    if local_files[fid].is_none() {
                        local_files[fid] = files.get(sqe.file_id);
                    }
                    let Some(ref file) = local_files[fid] else {
                        cqe_batch[immediate_err_count] = Cqe {
                            user_data: sqe.user_data,
                            res: -libc::EBADF,
                            flags: 0,
                        };
                        immediate_err_count += 1;
                        continue;
                    };

                    let dst = unsafe { iov_ptr.add(sqe.iov_offset as usize) };
                    let read_e = opcode::Read::new(types::Fd(file.as_raw_fd()), dst, sqe.len)
                        .offset(sqe.file_offset)
                        .build()
                        .user_data(sqe.user_data);

                    unsafe {
                        if uring.submission().push(&read_e).is_err() {
                            // SQ temporarily full: submit first then push.
                            uring.submit()?;
                            uring
                                .submission()
                                .push(&read_e)
                                .expect("io_uring SQ full after submit");
                        }
                    }
                    pushed_to_uring += 1;
                    in_flight += 1;
                }
            }
        }

        if immediate_err_count > 0 {
            let mut off = 0;
            while off < immediate_err_count {
                off += ring.push_cqes(&cqe_batch[off..immediate_err_count]);
            }
        }

        // 2. Submit newly queued io_uring ops; if nothing more to submit while IOs are in flight,
        // wait for at least 1 completion so we avoid busy-burning CPU waiting on the kernel.
        if pushed_to_uring > 0 {
            uring.submit()?;
        } else if in_flight > 0 && uring.completion().is_empty() {
            uring.submit_and_wait(1)?;
        }

        // 3. Reap all ready io_uring completions and publish them to Ior CQ in one batch.
        let mut cqe_count = 0usize;
        {
            let mut cq = uring.completion();
            while cqe_count < cqe_batch.len() {
                let Some(kcqe) = cq.next() else {
                    break;
                };
                cqe_batch[cqe_count] = Cqe {
                    user_data: kcqe.user_data(),
                    res: kcqe.result(),
                    flags: 0,
                };
                cqe_count += 1;
                in_flight -= 1;
            }
        }
        if cqe_count > 0 {
            idle_spins = 0;
            let mut off = 0;
            while off < cqe_count {
                off += ring.push_cqes(&cqe_batch[off..cqe_count]);
            }
            continue;
        }

        // 4. Adaptive spin-then-sleep when completely idle.
        if in_flight == 0 && pushed_to_uring == 0 {
            if idle_spins < 4096 {
                idle_spins += 1;
                std::hint::spin_loop();
            } else {
                thread::sleep(Duration::from_micros(50));
            }
        }
    }

    // Drain any in-flight io_uring operations before unmapping Iov so kernel DMA never hits
    // unmapped memory.
    while in_flight > 0 {
        let _ = uring.submit_and_wait(1);
        let mut cq = uring.completion();
        while cq.next().is_some() {
            in_flight -= 1;
        }
    }
    Ok(())
}
