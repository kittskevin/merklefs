//! Lock-free single-producer / single-consumer (SPSC) ring buffer (`Ior`) in shared memory.
//!
//! Layout inside the shared `memfd`:
//!   [0..64)    IorHeader (magic, version, capacity, mask, shutdown)
//!   [64..128)  sq_tail (cache-line padded, written by client)
//!   [128..192) sq_head (cache-line padded, written by daemon)
//!   [192..256) cq_tail (cache-line padded, written by daemon)
//!   [256..320) cq_head (cache-line padded, written by client)
//!   [320..)    Sqe[capacity] followed by Cqe[capacity]

use std::io;
use std::ptr;
use std::sync::atomic::{AtomicU32, Ordering};

pub const IOR_MAGIC: u32 = 0x5552_4231; // "URB1"
pub const IOR_VERSION: u32 = 1;

const SQ_OFFSET: usize = 320;

#[repr(C, align(64))]
struct IorHeader {
    magic: u32,
    version: u32,
    capacity: u32,
    mask: u32,
    shutdown: AtomicU32,
    sq_offset: u32,
    cq_offset: u32,
    _reserved: u32,
}

#[repr(C, align(64))]
struct PaddedAtomicU32 {
    val: AtomicU32,
}

#[repr(C)]
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct Sqe {
    pub user_data: u64,
    pub file_offset: u64,
    pub iov_offset: u32,
    pub len: u32,
    pub file_id: u32,
    pub flags: u32,
}

#[repr(C)]
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct Cqe {
    pub user_data: u64,
    pub res: i32,
    pub flags: u32,
}

const _: () = {
    assert!(std::mem::size_of::<IorHeader>() == 64);
    assert!(std::mem::size_of::<PaddedAtomicU32>() == 64);
    assert!(std::mem::size_of::<Sqe>() == 32);
    assert!(std::mem::size_of::<Cqe>() == 16);
};

/// Compute required byte size (page-aligned up to 4096) for an `Ior` ring with `capacity` entries.
pub fn ior_byte_size(capacity: u32) -> io::Result<usize> {
    if capacity < 2 || !capacity.is_power_of_two() {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            "ring capacity must be a power of two >= 2",
        ));
    }
    let cap = capacity as usize;
    let total = SQ_OFFSET + cap * std::mem::size_of::<Sqe>() + cap * std::mem::size_of::<Cqe>();
    Ok((total + 4095) & !4095)
}

/// View over a mapped `Ior` shared-memory region.
///
/// Safety: The backing mapping (`base`, `len`) must outlive `IorRing` and be exclusively
/// used in SPSC fashion (one client thread writing SQ / reading CQ; one daemon thread
/// reading SQ / writing CQ).
pub struct IorRing {
    base: *mut u8,
    capacity: u32,
    mask: u32,
    sq_ptr: *mut Sqe,
    cq_ptr: *mut Cqe,
}

// Safe to move the view to its single owning producer or consumer thread.
unsafe impl Send for IorRing {}

impl IorRing {
    /// Initialize a fresh `Ior` ring header in newly allocated zeroed shared memory.
    ///
    /// # Safety
    /// `base` must be 64-byte aligned and point to at least `ior_byte_size(capacity)` writable bytes.
    pub unsafe fn init_in_place(base: *mut u8, len: usize, capacity: u32) -> io::Result<Self> {
        let needed = ior_byte_size(capacity)?;
        if len < needed || (base as usize) % 64 != 0 {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "shared memory buffer too small or misaligned for IorRing",
            ));
        }

        let cq_offset = SQ_OFFSET + (capacity as usize) * std::mem::size_of::<Sqe>();
        let hdr = base as *mut IorHeader;
        ptr::write(
            hdr,
            IorHeader {
                magic: IOR_MAGIC,
                version: IOR_VERSION,
                capacity,
                mask: capacity - 1,
                shutdown: AtomicU32::new(0),
                sq_offset: SQ_OFFSET as u32,
                cq_offset: cq_offset as u32,
                _reserved: 0,
            },
        );

        let ring = Self {
            base,
            capacity,
            mask: capacity - 1,
            sq_ptr: base.add(SQ_OFFSET) as *mut Sqe,
            cq_ptr: base.add(cq_offset) as *mut Cqe,
        };
        ring.sq_tail().store(0, Ordering::Relaxed);
        ring.sq_head().store(0, Ordering::Relaxed);
        ring.cq_tail().store(0, Ordering::Relaxed);
        ring.cq_head().store(0, Ordering::Relaxed);
        std::sync::atomic::fence(Ordering::Release);
        Ok(ring)
    }

    /// Attach to an existing `Ior` ring initialized by the peer.
    ///
    /// # Safety
    /// `base` must be 64-byte aligned and point to `len` readable/writable bytes of shared memory.
    pub unsafe fn attach(base: *mut u8, len: usize) -> io::Result<Self> {
        if len < SQ_OFFSET || (base as usize) % 64 != 0 {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                "Ior mapping too small or misaligned",
            ));
        }
        std::sync::atomic::fence(Ordering::Acquire);
        let hdr = &*(base as *const IorHeader);
        if hdr.magic != IOR_MAGIC || hdr.version != IOR_VERSION {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                format!("invalid Ior header magic={:#x} version={}", hdr.magic, hdr.version),
            ));
        }
        let capacity = hdr.capacity;
        let needed = ior_byte_size(capacity)?;
        if len < needed || hdr.mask != capacity - 1 {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                "Ior mapping smaller than declared capacity",
            ));
        }
        let sq_off = hdr.sq_offset as usize;
        let cq_off = hdr.cq_offset as usize;
        if sq_off != SQ_OFFSET
            || cq_off != SQ_OFFSET + (capacity as usize) * std::mem::size_of::<Sqe>()
        {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                "invalid Ior ring offsets",
            ));
        }
        Ok(Self {
            base,
            capacity,
            mask: hdr.mask,
            sq_ptr: base.add(sq_off) as *mut Sqe,
            cq_ptr: base.add(cq_off) as *mut Cqe,
        })
    }

    #[inline]
    pub fn capacity(&self) -> u32 {
        self.capacity
    }

    #[inline]
    fn header(&self) -> &IorHeader {
        unsafe { &*(self.base as *const IorHeader) }
    }

    #[inline]
    fn sq_tail(&self) -> &AtomicU32 {
        unsafe { &(*(self.base.add(64) as *const PaddedAtomicU32)).val }
    }

    #[inline]
    fn sq_head(&self) -> &AtomicU32 {
        unsafe { &(*(self.base.add(128) as *const PaddedAtomicU32)).val }
    }

    #[inline]
    fn cq_tail(&self) -> &AtomicU32 {
        unsafe { &(*(self.base.add(192) as *const PaddedAtomicU32)).val }
    }

    #[inline]
    fn cq_head(&self) -> &AtomicU32 {
        unsafe { &(*(self.base.add(256) as *const PaddedAtomicU32)).val }
    }

    #[inline]
    pub fn signal_shutdown(&self) {
        self.header().shutdown.store(1, Ordering::Release);
    }

    #[inline]
    pub fn is_shutdown(&self) -> bool {
        self.header().shutdown.load(Ordering::Acquire) != 0
    }

    /// Client: push a batch of SQEs into the submission queue. Returns number pushed.
    #[inline]
    pub fn push_sqes(&self, sqes: &[Sqe]) -> usize {
        let tail = self.sq_tail().load(Ordering::Relaxed);
        let head = self.sq_head().load(Ordering::Acquire);
        let avail = self.capacity.wrapping_sub(tail.wrapping_sub(head)) as usize;
        let count = sqes.len().min(avail);
        if count == 0 {
            return 0;
        }
        for (i, sqe) in sqes.iter().take(count).enumerate() {
            let slot = (tail.wrapping_add(i as u32) & self.mask) as usize;
            unsafe {
                ptr::write(self.sq_ptr.add(slot), *sqe);
            }
        }
        self.sq_tail()
            .store(tail.wrapping_add(count as u32), Ordering::Release);
        count
    }

    /// Daemon: pop up to `out.len()` SQEs from the submission queue.
    #[inline]
    pub fn pop_sqes(&self, out: &mut [Sqe]) -> usize {
        let head = self.sq_head().load(Ordering::Relaxed);
        let tail = self.sq_tail().load(Ordering::Acquire);
        let avail = tail.wrapping_sub(head) as usize;
        let count = out.len().min(avail);
        if count == 0 {
            return 0;
        }
        for (i, dst) in out.iter_mut().take(count).enumerate() {
            let slot = (head.wrapping_add(i as u32) & self.mask) as usize;
            *dst = unsafe { ptr::read(self.sq_ptr.add(slot)) };
        }
        self.sq_head()
            .store(head.wrapping_add(count as u32), Ordering::Release);
        count
    }

    /// Daemon: push a batch of CQEs into the completion queue. Returns number pushed.
    #[inline]
    pub fn push_cqes(&self, cqes: &[Cqe]) -> usize {
        let tail = self.cq_tail().load(Ordering::Relaxed);
        let head = self.cq_head().load(Ordering::Acquire);
        let avail = self.capacity.wrapping_sub(tail.wrapping_sub(head)) as usize;
        let count = cqes.len().min(avail);
        if count == 0 {
            return 0;
        }
        for (i, cqe) in cqes.iter().take(count).enumerate() {
            let slot = (tail.wrapping_add(i as u32) & self.mask) as usize;
            unsafe {
                ptr::write(self.cq_ptr.add(slot), *cqe);
            }
        }
        self.cq_tail()
            .store(tail.wrapping_add(count as u32), Ordering::Release);
        count
    }

    /// Client: pop up to `out.len()` CQEs from the completion queue.
    #[inline]
    pub fn pop_cqes(&self, out: &mut [Cqe]) -> usize {
        let head = self.cq_head().load(Ordering::Relaxed);
        let tail = self.cq_tail().load(Ordering::Acquire);
        let avail = tail.wrapping_sub(head) as usize;
        let count = out.len().min(avail);
        if count == 0 {
            return 0;
        }
        for (i, dst) in out.iter_mut().take(count).enumerate() {
            let slot = (head.wrapping_add(i as u32) & self.mask) as usize;
            *dst = unsafe { ptr::read(self.cq_ptr.add(slot)) };
        }
        self.cq_head()
            .store(head.wrapping_add(count as u32), Ordering::Release);
        count
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::Arc;
    use std::thread;

    #[repr(align(64))]
    struct AlignedBuf([u8; 65536]);

    #[test]
    fn spsc_wraparound_and_stress() {
        let mut buf = Box::new(AlignedBuf([0u8; 65536]));
        let ptr = buf.0.as_mut_ptr();
        let len = buf.0.len();

        let prod = unsafe { IorRing::init_in_place(ptr, len, 64).unwrap() };
        let cons = unsafe { IorRing::attach(ptr, len).unwrap() };

        let total = 20_000u64;
        let prod_done = Arc::new(AtomicU32::new(0));
        let prod_done_c = Arc::clone(&prod_done);

        let worker = thread::spawn(move || {
            let mut batch = [Sqe::default(); 16];
            let mut cqes = [Cqe::default(); 16];
            let mut seen = 0u64;
            while seen < total {
                let n = cons.pop_sqes(&mut batch);
                if n == 0 {
                    thread::yield_now();
                    continue;
                }
                for i in 0..n {
                    assert_eq!(batch[i].user_data, seen);
                    cqes[i] = Cqe {
                        user_data: batch[i].user_data,
                        res: batch[i].len as i32,
                        flags: 0,
                    };
                    seen += 1;
                }
                let mut pushed = 0;
                while pushed < n {
                    pushed += cons.push_cqes(&cqes[pushed..n]);
                }
            }
            prod_done_c.store(1, Ordering::Release);
        });

        let mut sent = 0u64;
        let mut reaped = 0u64;
        let mut cqe_buf = [Cqe::default(); 16];
        while reaped < total {
            if sent < total {
                let sqe = Sqe {
                    user_data: sent,
                    file_offset: sent * 4096,
                    iov_offset: 0,
                    len: 4096,
                    file_id: 1,
                    flags: 0,
                };
                if prod.push_sqes(&[sqe]) == 1 {
                    sent += 1;
                }
            }
            let n = prod.pop_cqes(&mut cqe_buf);
            for cqe in &cqe_buf[..n] {
                assert_eq!(cqe.user_data, reaped);
                assert_eq!(cqe.res, 4096);
                reaped += 1;
            }
        }
        worker.join().unwrap();
        assert_eq!(prod_done.load(Ordering::Acquire), 1);
    }
}
