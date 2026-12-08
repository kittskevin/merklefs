//! Kernel-compliant per-inode FUSE I/O mode state machine (`fs/fuse/iomode.c`)
//! and refcounted LRU-bounded `BackingIdCache` (strictly inside `merklefs-fuse`).
//!
//! Enforces Linux kernel FUSE passthrough invariants:
//! - Never mixes `FOPEN_PASSTHROUGH` and page-cached opens on the same inode simultaneously (`EIO`).
//! - Never attaches two different `backing_id`s to the same inode concurrently (`EIO`).
//! - When a writable open arrives while RO passthrough handles are still active (`open_count > 0`),
//!   replies `FOPEN_PASSTHROUGH | FOPEN_DIRECT_IO` with the *existing* CAS `backing_id`, routing
//!   the writer's I/O through the daemon's `DirtyScratch` fd with zero `EIO`.
//! - Never closes/recycles a `backing_id` while any open handle or in-flight `OPEN` reply uses it.

use std::collections::{HashMap, VecDeque};

use merklefs_cas::CasFd;
use merklefs_delta::InodeId;
use merklefs_format::Hash256;
use parking_lot::Mutex;

use crate::ffi::{self, FuseReq};

/// Trait abstracting raw fd extraction for passthrough backing handles (allows unit tests
/// without real OS fds).
pub(crate) trait BackingFd {
    fn raw_fd(&self) -> i32;
}

impl BackingFd for CasFd {
    fn raw_fd(&self) -> i32 {
        self.as_raw_fd()
    }
}

/// Trait abstracting libfuse passthrough open/close syscalls (allows deterministic unit testing).
pub(crate) trait PassthroughOps {
    /// # Safety
    /// `req` must be a live, un-replied libfuse request handle.
    unsafe fn open_backing(&self, req: FuseReq, fd: i32) -> i32;

    /// # Safety
    /// `req` must be a live, un-replied libfuse request handle.
    unsafe fn close_backing(&self, req: FuseReq, backing_id: i32);
}

pub(crate) struct FfiPassthroughOps;

impl PassthroughOps for FfiPassthroughOps {
    unsafe fn open_backing(&self, req: FuseReq, fd: i32) -> i32 {
        ffi::mk_passthrough_open(req, fd)
    }

    unsafe fn close_backing(&self, req: FuseReq, backing_id: i32) {
        ffi::mk_passthrough_close(req, backing_id);
    }
}

/// Per-open handle classification recorded in `merklefs-fuse`'s open-handle table.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum HandleMode {
    /// Standard daemon-managed page-cached handle.
    Cached,
    /// `FOPEN_PASSTHROUGH` read-only handle bound to a CAS `backing_id`.
    PassthroughRo { backing_id: i32 },
    /// `FOPEN_PASSTHROUGH | FOPEN_DIRECT_IO` writable/direct handle sharing the existing
    /// CAS `backing_id` during an overlapping RO+RW CoW transition, while routing reads/writes
    /// through daemon `read()`/`write()` against `DirtyScratch`.
    PassthroughDirectDaemon { backing_id: i32 },
    /// Pure daemon `FOPEN_DIRECT_IO` handle (used for `DirtyScratch` writes with zero stale cache).
    DirectDaemon,
}

#[derive(Debug, Clone, Copy)]
pub(crate) struct OpenDecision {
    pub backing_id: i32,
    pub direct_io: bool,
    pub mode: HandleMode,
}

struct BackingSlot<F> {
    backing_id: i32,
    content_id: Hash256,
    _cas_fd: F,
    /// Active kernel opens (both RO passthrough and overlapping PassthroughDirectDaemon).
    open_count: u32,
    /// True once CoW/truncate/advance_base invalidated this backing; forbids new pure-RO
    /// passthrough opens on the stale CAS backing.
    cow_invalidated: bool,
    tick: u64,
}

pub(crate) struct BackingIdTable<O: PassthroughOps = FfiPassthroughOps, F: BackingFd = CasFd> {
    max_cached_backings: usize,
    ops: O,
    inner: Mutex<BackingInner<F>>,
}

struct BackingInner<F> {
    slots: HashMap<InodeId, BackingSlot<F>>,
    /// Tracks inodes that currently have only `Cached` (non-passthrough) opens.
    cached_only: HashMap<InodeId, u32>,
    /// Kernel `backing_id`s whose slots were dropped without a live `FuseReq` (e.g., failed
    /// `mk_reply_open` or out-of-band `advance_base` invalidation); closed on next FUSE request.
    pending_close: Vec<i32>,
    lru: VecDeque<(InodeId, u64)>,
    tick: u64,
    pub passthrough_opens: u64,
    pub daemon_opens: u64,
}

impl BackingIdTable<FfiPassthroughOps, CasFd> {
    pub(crate) fn new(max_cached_backings: usize) -> Self {
        Self::with_ops(max_cached_backings, FfiPassthroughOps)
    }
}

impl<O: PassthroughOps, F: BackingFd> BackingIdTable<O, F> {
    pub(crate) fn with_ops(max_cached_backings: usize, ops: O) -> Self {
        Self {
            max_cached_backings: max_cached_backings.max(64),
            ops,
            inner: Mutex::new(BackingInner {
                slots: HashMap::new(),
                cached_only: HashMap::new(),
                pending_close: Vec::new(),
                lru: VecDeque::new(),
                tick: 0,
                passthrough_opens: 0,
                daemon_opens: 0,
            }),
        }
    }

    pub(crate) fn open_counts(&self) -> (u64, u64, usize) {
        let g = self.inner.lock();
        (g.passthrough_opens, g.daemon_opens, g.slots.len())
    }

    unsafe fn drain_pending_closes_locked(&self, g: &mut BackingInner<F>, req: FuseReq) {
        for bid in g.pending_close.drain(..) {
            self.ops.close_backing(req, bid);
        }
    }

    /// Decide FUSE open flags for a **read-only** `BaseBlob` eligible for `FUSE_PASSTHROUGH`
    /// (`size > passthrough_threshold` and kernel negotiated `FUSE_CAP_PASSTHROUGH`).
    ///
    /// # Safety
    /// `req` must be a live, un-replied libfuse request handle.
    pub(crate) unsafe fn open_ro_passthrough(
        &self,
        req: FuseReq,
        ino: InodeId,
        content_id: Hash256,
        cas_fd: F,
    ) -> OpenDecision {
        let mut g = self.inner.lock();
        self.drain_pending_closes_locked(&mut g, req);

        // Kernel forbids opening passthrough while non-passthrough cached opens exist on `ino`.
        if g.cached_only.get(&ino).copied().unwrap_or(0) > 0 {
            *g.cached_only.entry(ino).or_insert(0) += 1;
            g.daemon_opens += 1;
            return OpenDecision {
                backing_id: 0,
                direct_io: false,
                mode: HandleMode::Cached,
            };
        }

        // Check an existing cached/active backing_id on this inode.
        if let Some(slot) = g.slots.get(&ino) {
            if !slot.cow_invalidated && slot.content_id == content_id {
                g.tick += 1;
                let t = g.tick;
                let slot = g.slots.get_mut(&ino).unwrap();
                slot.open_count += 1;
                let bid = slot.backing_id;
                slot.tick = t;
                g.lru.push_back((ino, t));
                g.passthrough_opens += 1;
                return OpenDecision {
                    backing_id: bid,
                    direct_io: false,
                    mode: HandleMode::PassthroughRo { backing_id: bid },
                };
            } else if slot.open_count == 0 {
                // Stale idle slot (either content_id changed after truncate+snapshot/advance_base
                // or cow_invalidated was marked): close the old backing_id and register a fresh one.
                let old = g.slots.remove(&ino).unwrap();
                self.ops.close_backing(req, old.backing_id);
            } else {
                // Old passthrough handle is still open on this inode (`open_count > 0`) while
                // the inode underwent CoW or content_id changed: keep kernel happy by sharing the
                // existing backing_id with FOPEN_DIRECT_IO so reads route through our daemon!
                let slot = g.slots.get_mut(&ino).unwrap();
                slot.cow_invalidated = true;
                slot.open_count += 1;
                let bid = slot.backing_id;
                g.daemon_opens += 1;
                return OpenDecision {
                    backing_id: bid,
                    direct_io: true,
                    mode: HandleMode::PassthroughDirectDaemon { backing_id: bid },
                };
            }
        }

        // Evict idle LRU backing_ids if we hit our per-connection cap.
        self.evict_idle_locked(&mut g, req, self.max_cached_backings.saturating_sub(1));

        // Register fresh kernel backing_id for this CAS fd.
        let bid = self.ops.open_backing(req, cas_fd.raw_fd());
        if bid <= 0 {
            // Passthrough registration failed (e.g., overlayfs -ELOOP): fall back gracefully!
            *g.cached_only.entry(ino).or_insert(0) += 1;
            g.daemon_opens += 1;
            return OpenDecision {
                backing_id: 0,
                direct_io: false,
                mode: HandleMode::Cached,
            };
        }

        g.tick += 1;
        let t = g.tick;
        g.slots.insert(
            ino,
            BackingSlot {
                backing_id: bid,
                content_id,
                _cas_fd: cas_fd,
                open_count: 1,
                cow_invalidated: false,
                tick: t,
            },
        );
        g.lru.push_back((ino, t));
        g.passthrough_opens += 1;
        OpenDecision {
            backing_id: bid,
            direct_io: false,
            mode: HandleMode::PassthroughRo { backing_id: bid },
        }
    }

    /// Decide FUSE open flags for a **daemon-managed** open (inline file, small <=16K file,
    /// chunked file, or writable `DirtyScratch` file after CoW).
    ///
    /// # Safety
    /// `req` must be a live, un-replied libfuse request handle.
    pub(crate) unsafe fn open_daemon(
        &self,
        req: FuseReq,
        ino: InodeId,
        is_writable_or_dirty: bool,
    ) -> OpenDecision {
        let mut g = self.inner.lock();
        self.drain_pending_closes_locked(&mut g, req);

        if let Some(slot) = g.slots.get_mut(&ino) {
            if is_writable_or_dirty {
                slot.cow_invalidated = true;
            }
            if slot.open_count == 0 {
                // No live kernel passthrough handles remain: close the idle backing_id cleanly!
                let old = g.slots.remove(&ino).unwrap();
                self.ops.close_backing(req, old.backing_id);
            } else {
                // An RO passthrough handle is still open on this inode!
                // Kernel `fs/fuse/iomode.c` requires FOPEN_PASSTHROUGH with the SAME backing_id;
                // adding FOPEN_DIRECT_IO routes all our reads/writes through daemon callbacks
                // against `DirtyScratch` with ZERO `EIO`!
                slot.open_count += 1;
                let bid = slot.backing_id;
                g.daemon_opens += 1;
                return OpenDecision {
                    backing_id: bid,
                    direct_io: true,
                    mode: HandleMode::PassthroughDirectDaemon { backing_id: bid },
                };
            }
        }

        g.daemon_opens += 1;
        if is_writable_or_dirty {
            // DirtyScratch uses FOPEN_DIRECT_IO so writes & fstat are 100% daemon-coherent
            // and never conflict with future SNAPSHOT seals.
            OpenDecision {
                backing_id: 0,
                direct_io: true,
                mode: HandleMode::DirectDaemon,
            }
        } else {
            *g.cached_only.entry(ino).or_insert(0) += 1;
            OpenDecision {
                backing_id: 0,
                direct_io: false,
                mode: HandleMode::Cached,
            }
        }
    }

    /// Invalidate any cached passthrough backing for `ino` (e.g., on `truncate` via `setattr`).
    /// Closes idle backings immediately; marks active backings `cow_invalidated` so they close
    /// once all handles release.
    ///
    /// # Safety
    /// `req` must be a live, un-replied libfuse request handle.
    pub(crate) unsafe fn invalidate_inode(&self, req: FuseReq, ino: InodeId) {
        let mut g = self.inner.lock();
        self.drain_pending_closes_locked(&mut g, req);
        let close_now = match g.slots.get_mut(&ino) {
            Some(slot) if slot.open_count == 0 => true,
            Some(slot) => {
                slot.cow_invalidated = true;
                false
            }
            None => false,
        };
        if close_now {
            if let Some(old) = g.slots.remove(&ino) {
                self.ops.close_backing(req, old.backing_id);
            }
        }
    }

    /// Invalidate cached passthrough backing for `ino` without a live `FuseReq` (e.g., after
    /// `advance_base` / `snapshot`). Idle slots are removed immediately and their kernel
    /// `backing_id` queued for close on the next FUSE request.
    pub(crate) fn invalidate_inode_deferred(&self, ino: InodeId) {
        let mut g = self.inner.lock();
        let drop_now = match g.slots.get_mut(&ino) {
            Some(slot) if slot.open_count == 0 => true,
            Some(slot) => {
                slot.cow_invalidated = true;
                false
            }
            None => false,
        };
        if drop_now {
            if let Some(old) = g.slots.remove(&ino) {
                g.pending_close.push(old.backing_id);
            }
        }
    }

    /// Called on `RELEASE` to decrement open counts and close invalidated/idle backing IDs.
    ///
    /// # Safety
    /// `req` must be a live, un-replied libfuse request handle.
    pub(crate) unsafe fn on_release(&self, req: FuseReq, ino: InodeId, mode: HandleMode) {
        let mut g = self.inner.lock();
        self.drain_pending_closes_locked(&mut g, req);
        match mode {
            HandleMode::Cached => {
                if let Some(cnt) = g.cached_only.get_mut(&ino) {
                    *cnt = cnt.saturating_sub(1);
                    if *cnt == 0 {
                        g.cached_only.remove(&ino);
                    }
                }
            }
            HandleMode::PassthroughRo { .. } | HandleMode::PassthroughDirectDaemon { .. } => {
                let should_close = if let Some(slot) = g.slots.get_mut(&ino) {
                    slot.open_count = slot.open_count.saturating_sub(1);
                    slot.open_count == 0 && slot.cow_invalidated
                } else {
                    false
                };
                if should_close {
                    if let Some(old) = g.slots.remove(&ino) {
                        self.ops.close_backing(req, old.backing_id);
                    }
                }
            }
            HandleMode::DirectDaemon => {}
        }
    }

    /// Release bookkeeping without a live `FuseReq` (used when `mk_reply_open` / `mk_reply_create`
    /// fails after consuming `req`). Any invalidated idle `backing_id` is queued for close on the
    /// next FUSE request.
    pub(crate) fn on_release_deferred(&self, ino: InodeId, mode: HandleMode) {
        let mut g = self.inner.lock();
        match mode {
            HandleMode::Cached => {
                if let Some(cnt) = g.cached_only.get_mut(&ino) {
                    *cnt = cnt.saturating_sub(1);
                    if *cnt == 0 {
                        g.cached_only.remove(&ino);
                    }
                }
            }
            HandleMode::PassthroughRo { .. } | HandleMode::PassthroughDirectDaemon { .. } => {
                let should_close = if let Some(slot) = g.slots.get_mut(&ino) {
                    slot.open_count = slot.open_count.saturating_sub(1);
                    slot.open_count == 0 && slot.cow_invalidated
                } else {
                    false
                };
                if should_close {
                    if let Some(old) = g.slots.remove(&ino) {
                        g.pending_close.push(old.backing_id);
                    }
                }
            }
            HandleMode::DirectDaemon => {}
        }
    }

    /// Close any idle backing_id for `ino` on `FORGET`.
    ///
    /// # Safety
    /// `req` must be a live, un-replied libfuse request handle.
    pub(crate) unsafe fn on_forget(&self, req: FuseReq, ino: InodeId) {
        let mut g = self.inner.lock();
        self.drain_pending_closes_locked(&mut g, req);
        let should_close = g.slots.get(&ino).is_some_and(|s| s.open_count == 0);
        if should_close {
            if let Some(old) = g.slots.remove(&ino) {
                self.ops.close_backing(req, old.backing_id);
            }
        }
    }

    unsafe fn evict_idle_locked(&self, g: &mut BackingInner<F>, req: FuseReq, target_max: usize) {
        let mut checked = 0usize;
        let max_checks = g.lru.len();
        while g.slots.len() > target_max && checked < max_checks {
            let Some((ino, tick)) = g.lru.pop_front() else {
                break;
            };
            checked += 1;
            let evict = g
                .slots
                .get(&ino)
                .is_some_and(|s| s.tick == tick && s.open_count == 0);
            if evict {
                if let Some(old) = g.slots.remove(&ino) {
                    self.ops.close_backing(req, old.backing_id);
                }
            } else if g.slots.get(&ino).is_some_and(|s| s.tick == tick) {
                g.lru.push_back((ino, tick));
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::ptr;
    use std::sync::atomic::{AtomicI32, Ordering};

    struct FakeFd(i32);
    impl BackingFd for FakeFd {
        fn raw_fd(&self) -> i32 {
            self.0
        }
    }

    struct MockOps {
        next_bid: AtomicI32,
        opened: Mutex<Vec<(i32, i32)>>,
        closed: Mutex<Vec<i32>>,
    }

    impl MockOps {
        fn new() -> Self {
            Self {
                next_bid: AtomicI32::new(10),
                opened: Mutex::new(Vec::new()),
                closed: Mutex::new(Vec::new()),
            }
        }

        fn closed_bids(&self) -> Vec<i32> {
            self.closed.lock().clone()
        }
    }

    impl PassthroughOps for MockOps {
        unsafe fn open_backing(&self, _req: FuseReq, fd: i32) -> i32 {
            let bid = self.next_bid.fetch_add(1, Ordering::Relaxed);
            self.opened.lock().push((fd, bid));
            bid
        }

        unsafe fn close_backing(&self, _req: FuseReq, backing_id: i32) {
            self.closed.lock().push(backing_id);
        }
    }

    #[test]
    fn content_id_mismatch_evicts_idle_backing_and_opens_fresh_one() {
        let table = BackingIdTable::with_ops(64, MockOps::new());
        let req = ptr::null_mut();
        let h1 = Hash256([0x11; 32]);
        let h2 = Hash256([0x22; 32]);

        // Initial RO passthrough open for h1 gets backing_id 10.
        let d1 = unsafe { table.open_ro_passthrough(req, 42, h1, FakeFd(101)) };
        assert_eq!(d1.mode, HandleMode::PassthroughRo { backing_id: 10 });
        assert!(!d1.direct_io);

        // Release leaves slot cached (open_count == 0).
        unsafe { table.on_release(req, 42, d1.mode) };
        assert!(table.ops.closed_bids().is_empty());

        // Same content_id reuses backing_id 10.
        let d2 = unsafe { table.open_ro_passthrough(req, 42, h1, FakeFd(101)) };
        assert_eq!(d2.mode, HandleMode::PassthroughRo { backing_id: 10 });
        unsafe { table.on_release(req, 42, d2.mode) };

        // After truncate + SNAPSHOT, inode has new content_id h2: must evict 10 and open 11!
        let d3 = unsafe { table.open_ro_passthrough(req, 42, h2, FakeFd(202)) };
        assert_eq!(d3.mode, HandleMode::PassthroughRo { backing_id: 11 });
        assert!(!d3.direct_io);
        assert_eq!(table.ops.closed_bids(), vec![10]);
    }

    #[test]
    fn content_id_mismatch_while_active_uses_direct_daemon_and_closes_on_last_release() {
        let table = BackingIdTable::with_ops(64, MockOps::new());
        let req = ptr::null_mut();
        let h1 = Hash256([0x11; 32]);
        let h2 = Hash256([0x22; 32]);

        let d1 = unsafe { table.open_ro_passthrough(req, 7, h1, FakeFd(101)) };
        assert_eq!(d1.mode, HandleMode::PassthroughRo { backing_id: 10 });

        // While d1 is still open, content_id changes to h2 -> must NOT reuse pure PassthroughRo!
        let d2 = unsafe { table.open_ro_passthrough(req, 7, h2, FakeFd(202)) };
        assert_eq!(
            d2.mode,
            HandleMode::PassthroughDirectDaemon { backing_id: 10 }
        );
        assert!(d2.direct_io);
        assert!(table.ops.closed_bids().is_empty());

        // Releasing d1 still leaves d2 open, so 10 stays alive.
        unsafe { table.on_release(req, 7, d1.mode) };
        assert!(table.ops.closed_bids().is_empty());

        // Releasing d2 drops open_count to 0 with cow_invalidated == true -> closes 10!
        unsafe { table.on_release(req, 7, d2.mode) };
        assert_eq!(table.ops.closed_bids(), vec![10]);

        // Next open on h2 gets fresh PassthroughRo backing_id 11!
        let d3 = unsafe { table.open_ro_passthrough(req, 7, h2, FakeFd(202)) };
        assert_eq!(d3.mode, HandleMode::PassthroughRo { backing_id: 11 });
        assert!(!d3.direct_io);
    }

    #[test]
    fn invalidate_inode_and_deferred_release_prevent_open_count_leak() {
        let table = BackingIdTable::with_ops(64, MockOps::new());
        let req = ptr::null_mut();
        let h1 = Hash256([0x33; 32]);

        let d1 = unsafe { table.open_ro_passthrough(req, 9, h1, FakeFd(301)) };
        assert_eq!(d1.mode, HandleMode::PassthroughRo { backing_id: 10 });

        // Simulate failed mk_reply_open: deferred release must decrement open_count back to 0.
        table.on_release_deferred(9, d1.mode);

        // Now invalidate_inode (e.g. truncate) sees open_count == 0 and closes 10 immediately!
        unsafe { table.invalidate_inode(req, 9) };
        assert_eq!(table.ops.closed_bids(), vec![10]);

        // Deferred invalidation (e.g. advance_base) removes idle slot and drains close on next req.
        let d2 = unsafe { table.open_ro_passthrough(req, 9, h1, FakeFd(301)) };
        assert_eq!(d2.mode, HandleMode::PassthroughRo { backing_id: 11 });
        unsafe { table.on_release(req, 9, d2.mode) };
        table.invalidate_inode_deferred(9);
        assert_eq!(table.open_counts().2, 0);
        // Next FUSE request drains pending close for 11.
        unsafe { table.on_forget(req, 999) };
        assert_eq!(table.ops.closed_bids(), vec![10, 11]);
    }
}
