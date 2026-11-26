//! Rust Mini-USRBIO client library:
//! Allocates shared-memory `Ior` (SPSC ring) + `Iov` (zero-copy buffer) via `memfd_create`,
//! attaches them to `usrbio-daemon` over Unix socket `SCM_RIGHTS`, registers files, and
//! submits batched zero-copy reads directly through the lock-free ring.

use std::io;
use std::os::unix::net::UnixStream;
use std::path::Path;

use usrbio_proto::ipc::{
    AttachRingReq, AttachRingResp, RegisterFileReq, RegisterFileResp, REG_FLAG_DIRECT,
};
use usrbio_proto::ring::{ior_byte_size, Cqe, IorRing, Sqe};
use usrbio_proto::shm::{send_with_fds, ShmRegion};

pub struct UsrbioRingClient {
    stream: UnixStream,
    _ior_shm: ShmRegion,
    iov_shm: ShmRegion,
    ring: IorRing,
    ring_id: u32,
}

impl UsrbioRingClient {
    /// Allocate a private SPSC `Ior` ring + `Iov` buffer and attach them to `sock_path`.
    pub fn connect(sock_path: &Path, capacity: u32, iov_size: usize) -> io::Result<Self> {
        let ior_size = ior_byte_size(capacity)?;
        let iov_aligned = (iov_size + 4095) & !4095;

        let ior_shm = ShmRegion::allocate("usrbio-ior", ior_size)?;
        let iov_shm = ShmRegion::allocate("usrbio-iov", iov_aligned)?;
        let ring = unsafe { IorRing::init_in_place(ior_shm.as_ptr(), ior_shm.len(), capacity)? };

        let mut stream = UnixStream::connect(sock_path)?;
        let req = AttachRingReq {
            capacity,
            ior_size: ior_size as u64,
            iov_size: iov_aligned as u64,
        };
        send_with_fds(
            &stream,
            &req.encode(),
            &[ior_shm.as_raw_fd(), iov_shm.as_raw_fd()],
        )?;
        let resp = AttachRingResp::read_from(&mut stream)?;
        if resp.status != 0 {
            return Err(io::Error::from_raw_os_error(-resp.status));
        }

        Ok(Self {
            stream,
            _ior_shm: ior_shm,
            iov_shm,
            ring,
            ring_id: resp.ring_id,
        })
    }

    pub fn ring_id(&self) -> u32 {
        self.ring_id
    }

    /// Register a file (relative to daemon's `--source`) and obtain `(file_id, file_size)`.
    pub fn register_file(&mut self, rel_path: &str, direct: bool) -> io::Result<(u32, u64)> {
        let req = RegisterFileReq {
            flags: if direct { REG_FLAG_DIRECT } else { 0 },
            rel_path: rel_path.to_string(),
        };
        req.write_to(&mut self.stream)?;
        let resp = RegisterFileResp::read_from(&mut self.stream)?;
        if resp.status != 0 {
            return Err(io::Error::from_raw_os_error(-resp.status));
        }
        Ok((resp.file_id, resp.file_size))
    }

    #[inline]
    pub fn push_sqes(&self, sqes: &[Sqe]) -> usize {
        self.ring.push_sqes(sqes)
    }

    #[inline]
    pub fn pop_cqes(&self, out: &mut [Cqe]) -> usize {
        self.ring.pop_cqes(out)
    }

    /// Zero-copy read-only view of a slice inside the shared `Iov` buffer.
    #[inline]
    pub fn iov_slice(&self, offset: usize, len: usize) -> &[u8] {
        assert!(offset + len <= self.iov_shm.len());
        unsafe { std::slice::from_raw_parts(self.iov_shm.as_ptr().add(offset), len) }
    }
}

impl Drop for UsrbioRingClient {
    fn drop(&mut self) {
        self.ring.signal_shutdown();
    }
}
