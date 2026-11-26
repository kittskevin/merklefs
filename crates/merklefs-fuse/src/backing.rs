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
use parking_lot::Mutex;

use crate::ffi::{self, FuseReq};

/// Per-open handle classification recorded in `merklefs-fuse`'s open-handle table.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum HandleMode {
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
pub struct OpenDecision {
    pub backing_id: i32,
    pub direct_io: bool,
    pub mode: HandleMode,
}

struct BackingSlot {
    backing_id: i32,
    _cas_fd: CasFd,
    /// Active kernel opens (both RO passthrough and overlapping PassthroughDirectDaemon).
    open_count: u32,
    /// Active cached-mode opens on this inode (mutually exclusive with passthrough in kernel!).
    cached_count: u32,
    /// True once CoW occurred; forbids new pure-RO passthrough opens on the stale CAS backing.
    cow_invalidated: bool,
    tick: u64,
}

pub struct BackingIdTable {
    max_cached_backings: usize,
    inner: Mutex<BackingInner>,
}

struct BackingInner {
    slots: HashMap<InodeId, BackingSlot>,
    /// Tracks inodes that currently have only `Cached` (non-passthrough) opens.
    cached_only: HashMap<InodeId, u32>,
    lru: VecDeque<(InodeId, u64)>,
    tick: u64,
    pub passthrough_opens: u64,
    pub daemon_opens: u64,
}

impl BackingIdTable {
    pub fn new(max_cached_backings: usize) -> Self {
        Self {
            max_cached_backings: max_cached_backings.max(64),
            inner: Mutex::new(BackingInner {
                slots: HashMap::new(),
                cached_only: HashMap::new(),
                lru: VecDeque::new(),
                tick: 0,
                passthrough_opens: 0,
                daemon_opens: 0,
            }),
        }
    }

    pub fn open_counts(&self) -> (u64, u64, usize) {
        let g = self.inner.lock();
        (g.passthrough_opens, g.daemon_opens, g.slots.len())
    }

    /// Decide FUSE open flags for a **read-only** `BaseBlob` eligible for `FUSE_PASSTHROUGH`
    /// (`size > passthrough_threshold` and kernel negotiated `FUSE_CAP_PASSTHROUGH`).
    pub fn open_ro_passthrough(&self, req: FuseReq, ino: InodeId, cas_fd: CasFd) -> OpenDecision {
        let mut g = self.inner.lock();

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

        // Reuse an existing valid backing_id on this inode if present.
        if g.slots.contains_key(&ino) {
            g.tick += 1;
            let t = g.tick;
            let slot = g.slots.get_mut(&ino).unwrap();
            if !slot.cow_invalidated {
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
            } else {
                // Inode underwent CoW while an old RO passthrough handle is still open:
                // keep kernel happy by sharing the existing backing_id with FOPEN_DIRECT_IO
                // so reads route through our daemon against the new DirtyScratch!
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
        Self::evict_idle_locked(&mut g, req, self.max_cached_backings.saturating_sub(1));

        // Register fresh kernel backing_id for this CAS fd.
        let bid = unsafe { ffi::mk_passthrough_open(req, cas_fd.as_raw_fd()) };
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
                _cas_fd: cas_fd,
                open_count: 1,
                cached_count: 0,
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
    pub fn open_daemon(&self, req: FuseReq, ino: InodeId, is_writable_or_dirty: bool) -> OpenDecision {
        let mut g = self.inner.lock();

        if let Some(slot) = g.slots.get_mut(&ino) {
            if is_writable_or_dirty {
                slot.cow_invalidated = true;
            }
            if slot.open_count == 0 {
                // No live kernel passthrough handles remain: close the idle backing_id cleanly!
                let old = g.slots.remove(&ino).unwrap();
                unsafe {
                    ffi::mk_passthrough_close(req, old.backing_id);
                }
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

    /// Called on `RELEASE` to decrement open counts and close invalidated/idle backing IDs.
    pub fn on_release(&self, req: FuseReq, ino: InodeId, mode: HandleMode) {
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
                        unsafe {
                            ffi::mk_passthrough_close(req, old.backing_id);
                        }
                    }
                }
            }
            HandleMode::DirectDaemon => {}
        }
    }

    /// Close any idle backing_id for `ino` on `FORGET`.
    pub fn on_forget(&self, req: FuseReq, ino: InodeId) {
        let mut g = self.inner.lock();
        let should_close = g
            .slots
            .get(&ino)
            .is_some_and(|s| s.open_count == 0 && s.cached_count == 0);
        if should_close {
            if let Some(old) = g.slots.remove(&ino) {
                unsafe {
                    ffi::mk_passthrough_close(req, old.backing_id);
                }
            }
        }
    }

    fn evict_idle_locked(g: &mut BackingInner, req: FuseReq, target_max: usize) {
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
                    unsafe {
                        ffi::mk_passthrough_close(req, old.backing_id);
                    }
                }
            } else if g.slots.get(&ino).is_some_and(|s| s.tick == tick) {
                g.lru.push_back((ino, tick));
            }
        }
    }
}
