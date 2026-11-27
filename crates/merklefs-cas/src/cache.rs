//! Sharded, byte-budgeted concurrent LRU cache for validated `DirShard` and `ExtentShard`s.

use std::collections::{HashMap, VecDeque};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;

use merklefs_format::{Hash256, ValidatedExtent, ValidatedShard};
use parking_lot::Mutex;

const NUM_BUCKETS: usize = 16;

#[derive(Debug, Clone, Copy, Default)]
pub struct CacheStats {
    pub hits: u64,
    pub misses: u64,
    pub inserts: u64,
    pub evictions: u64,
    pub bytes: u64,
    pub entries: u64,
}

#[derive(Clone)]
enum CachedMeta {
    Dir(Arc<ValidatedShard>),
    Extent(Arc<ValidatedExtent>),
}

impl CachedMeta {
    fn byte_len(&self) -> usize {
        match self {
            CachedMeta::Dir(s) => s.byte_len(),
            CachedMeta::Extent(e) => 32 + e.chunk_count() * 32,
        }
    }
}

struct Bucket {
    map: HashMap<Hash256, (CachedMeta, u64)>,
    lru: VecDeque<(Hash256, u64)>,
    bytes: usize,
    tick: u64,
}

impl Bucket {
    fn new() -> Self {
        Self {
            map: HashMap::new(),
            lru: VecDeque::new(),
            bytes: 0,
            tick: 0,
        }
    }

    fn get(&mut self, id: &Hash256) -> Option<CachedMeta> {
        let entry = self.map.get_mut(id)?;
        self.tick += 1;
        entry.1 = self.tick;
        let val = entry.0.clone();
        self.lru.push_back((*id, self.tick));
        if self.lru.len() > self.map.len().saturating_mul(4).max(64) {
            self.compact_lru();
        }
        Some(val)
    }

    fn insert(&mut self, id: Hash256, val: CachedMeta, budget: usize) -> u64 {
        let sz = val.byte_len();
        self.tick += 1;
        let t = self.tick;
        if let Some((old, _)) = self.map.insert(id, (val, t)) {
            self.bytes = self.bytes.saturating_sub(old.byte_len());
        }
        self.bytes += sz;
        self.lru.push_back((id, t));

        let mut evicted = 0u64;
        while self.bytes > budget && self.map.len() > 1 {
            let Some((cand, cand_tick)) = self.lru.pop_front() else {
                break;
            };
            if let Some((_, live_tick)) = self.map.get(&cand) {
                if *live_tick == cand_tick {
                    if let Some((removed, _)) = self.map.remove(&cand) {
                        self.bytes = self.bytes.saturating_sub(removed.byte_len());
                        evicted += 1;
                    }
                }
            }
        }
        evicted
    }

    fn compact_lru(&mut self) {
        let mut fresh = VecDeque::with_capacity(self.map.len());
        while let Some((k, t)) = self.lru.pop_front() {
            if let Some((_, live_t)) = self.map.get(&k) {
                if *live_t == t {
                    fresh.push_back((k, t));
                }
            }
        }
        self.lru = fresh;
    }
}

/// Host-wide 16-way sharded LRU cache for validated metadata shards.
pub struct ShardCache {
    buckets: [Mutex<Bucket>; NUM_BUCKETS],
    per_bucket_budget: usize,
    hits: AtomicU64,
    misses: AtomicU64,
    inserts: AtomicU64,
    evictions: AtomicU64,
}

impl ShardCache {
    pub fn new(total_budget_bytes: usize) -> Self {
        let per_bucket = (total_budget_bytes / NUM_BUCKETS).max(64 * 1024);
        Self {
            buckets: std::array::from_fn(|_| Mutex::new(Bucket::new())),
            per_bucket_budget: per_bucket,
            hits: AtomicU64::new(0),
            misses: AtomicU64::new(0),
            inserts: AtomicU64::new(0),
            evictions: AtomicU64::new(0),
        }
    }

    #[inline]
    fn bucket_idx(id: &Hash256) -> usize {
        (id.as_bytes()[0] as usize) & (NUM_BUCKETS - 1)
    }

    pub fn get_dir(&self, id: &Hash256) -> Option<Arc<ValidatedShard>> {
        let mut b = self.buckets[Self::bucket_idx(id)].lock();
        match b.get(id) {
            Some(CachedMeta::Dir(s)) => {
                self.hits.fetch_add(1, Ordering::Relaxed);
                Some(s)
            }
            _ => {
                self.misses.fetch_add(1, Ordering::Relaxed);
                None
            }
        }
    }

    pub fn get_extent(&self, id: &Hash256) -> Option<Arc<ValidatedExtent>> {
        let mut b = self.buckets[Self::bucket_idx(id)].lock();
        match b.get(id) {
            Some(CachedMeta::Extent(e)) => {
                self.hits.fetch_add(1, Ordering::Relaxed);
                Some(e)
            }
            _ => {
                self.misses.fetch_add(1, Ordering::Relaxed);
                None
            }
        }
    }

    /// Clear all cached metadata shards (called after GC eviction so evicted shards
    /// are never served from RAM as still-present).
    pub fn clear(&self) {
        for bucket in &self.buckets {
            let mut b = bucket.lock();
            b.map.clear();
            b.lru.clear();
            b.bytes = 0;
        }
    }

    pub fn put_dir(&self, shard: Arc<ValidatedShard>) {
        let id = shard.id();
        let mut b = self.buckets[Self::bucket_idx(&id)].lock();
        let ev = b.insert(id, CachedMeta::Dir(shard), self.per_bucket_budget);
        self.inserts.fetch_add(1, Ordering::Relaxed);
        if ev > 0 {
            self.evictions.fetch_add(ev, Ordering::Relaxed);
        }
    }

    pub fn put_extent(&self, ext: Arc<ValidatedExtent>) {
        let id = ext.id();
        let mut b = self.buckets[Self::bucket_idx(&id)].lock();
        let ev = b.insert(id, CachedMeta::Extent(ext), self.per_bucket_budget);
        self.inserts.fetch_add(1, Ordering::Relaxed);
        if ev > 0 {
            self.evictions.fetch_add(ev, Ordering::Relaxed);
        }
    }

    pub fn stats(&self) -> CacheStats {
        let mut bytes = 0u64;
        let mut entries = 0u64;
        for b in &self.buckets {
            let g = b.lock();
            bytes += g.bytes as u64;
            entries += g.map.len() as u64;
        }
        CacheStats {
            hits: self.hits.load(Ordering::Relaxed),
            misses: self.misses.load(Ordering::Relaxed),
            inserts: self.inserts.load(Ordering::Relaxed),
            evictions: self.evictions.load(Ordering::Relaxed),
            bytes,
            entries,
        }
    }
}
