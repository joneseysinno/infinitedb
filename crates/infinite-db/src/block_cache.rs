//! Decoded pages of sealed blocks under a byte budget (D-050-51).
//!
//! Every shard of one database shares one cache. A block's pages enter it
//! when the block is sealed and durable, or one at a time when a read
//! decodes a page of its file again, and leave it when the resident bytes
//! pass the budget, least recently used first. The unit is a page of about
//! 16 KiB of file, not a block, so a miss costs one small read and decode.
//! Eviction only drops the cache's own `Arc`: a reader holding decoded
//! claims keeps them until the reader lets go. With no budget the cache
//! keeps nothing itself; every block stays pinned in its handle, as before,
//! and the cache only counts the bytes.

use std::collections::HashMap;
use std::io;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};

use crate::block::{BlockId, approx_claim_bytes};
use crate::claim::Claim;

/// A page of a block: the block and the page's number in it.
pub type PageKey = (BlockId, u32);

/// Counters for [`BlockCache`], from `Database::block_cache_stats`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub struct BlockCacheStats {
    /// `None`: unbounded, every sealed block stays decoded in memory.
    pub budget_bytes: Option<u64>,
    /// Estimated bytes of decoded blocks held now (by the cache, or pinned
    /// when unbounded).
    pub resident_bytes: u64,
    /// Pages the cache holds now (0 when unbounded).
    pub resident_pages: u64,
    pub hits: u64,
    /// Reads that had to decode a block file again.
    pub misses: u64,
    pub evictions: u64,
}

struct Entry {
    claims: Arc<[Claim]>,
    bytes: u64,
    used: u64,
}

#[derive(Default)]
struct State {
    entries: HashMap<PageKey, Entry>,
    resident: u64,
    tick: u64,
}

pub struct BlockCache {
    budget: Option<u64>,
    state: Mutex<State>,
    pinned: AtomicU64,
    hits: AtomicU64,
    misses: AtomicU64,
    evictions: AtomicU64,
}

impl BlockCache {
    /// `None` is unbounded. `Some(0)` keeps no decoded block past the read
    /// that needed it.
    pub fn new(budget: Option<u64>) -> Self {
        Self {
            budget,
            state: Mutex::new(State::default()),
            pinned: AtomicU64::new(0),
            hits: AtomicU64::new(0),
            misses: AtomicU64::new(0),
            evictions: AtomicU64::new(0),
        }
    }

    pub fn is_bounded(&self) -> bool {
        self.budget.is_some()
    }

    pub fn stats(&self) -> BlockCacheStats {
        let state = self.state.lock().expect("block cache lock");
        BlockCacheStats {
            budget_bytes: self.budget,
            resident_bytes: state.resident + self.pinned.load(Ordering::Relaxed),
            resident_pages: state.entries.len() as u64,
            hits: self.hits.load(Ordering::Relaxed),
            misses: self.misses.load(Ordering::Relaxed),
            evictions: self.evictions.load(Ordering::Relaxed),
        }
    }

    /// The cached page, or `load`'s claims, cached.
    pub fn get_or_load(
        &self,
        key: PageKey,
        load: impl FnOnce() -> io::Result<Vec<Claim>>,
    ) -> io::Result<Arc<[Claim]>> {
        if let Some(claims) = self.get(key) {
            self.hits.fetch_add(1, Ordering::Relaxed);
            return Ok(claims);
        }
        self.misses.fetch_add(1, Ordering::Relaxed);
        // Decode outside the lock: other pages stay readable meanwhile.
        let claims: Arc<[Claim]> = Arc::from(load()?);
        self.insert(key, Arc::clone(&claims));
        Ok(claims)
    }

    fn get(&self, key: PageKey) -> Option<Arc<[Claim]>> {
        let mut state = self.state.lock().expect("block cache lock");
        state.tick += 1;
        let tick = state.tick;
        let entry = state.entries.get_mut(&key)?;
        entry.used = tick;
        Some(Arc::clone(&entry.claims))
    }

    /// Cache a page, then evict least recently used pages past the budget.
    /// A page larger than the whole budget is not kept.
    pub fn insert(&self, id: PageKey, claims: Arc<[Claim]>) {
        let Some(budget) = self.budget else {
            return;
        };
        let bytes = claims.iter().map(approx_claim_bytes).sum::<u64>()
            + (claims.len() * std::mem::size_of::<Claim>()) as u64;
        let mut state = self.state.lock().expect("block cache lock");
        if bytes > budget {
            return;
        }
        state.tick += 1;
        let tick = state.tick;
        if let Some(old) = state.entries.insert(
            id,
            Entry {
                claims,
                bytes,
                used: tick,
            },
        ) {
            state.resident -= old.bytes;
        }
        state.resident += bytes;
        while state.resident > budget {
            let Some(victim) = state
                .entries
                .iter()
                .filter(|(key, _)| **key != id)
                .min_by_key(|(_, entry)| entry.used)
                .map(|(key, _)| *key)
            else {
                break;
            };
            if let Some(entry) = state.entries.remove(&victim) {
                state.resident -= entry.bytes;
                self.evictions.fetch_add(1, Ordering::Relaxed);
            }
        }
    }

    /// Drop a page without counting an eviction (its handle pinned it).
    pub fn forget(&self, key: PageKey) {
        let mut state = self.state.lock().expect("block cache lock");
        if let Some(entry) = state.entries.remove(&key) {
            state.resident -= entry.bytes;
        }
    }

    pub(crate) fn note_pinned(&self, bytes: u64) {
        self.pinned.fetch_add(bytes, Ordering::Relaxed);
    }

    pub(crate) fn note_unpinned(&self, bytes: u64) {
        let mut now = self.pinned.load(Ordering::Relaxed);
        loop {
            match self.pinned.compare_exchange_weak(
                now,
                now.saturating_sub(bytes),
                Ordering::Relaxed,
                Ordering::Relaxed,
            ) {
                Ok(_) => break,
                Err(seen) => now = seen,
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::ids::{NodeId, RevisionId, SpaceId};
    use crate::kind::Kind;

    fn block(n: u128) -> Arc<[Claim]> {
        Arc::from(vec![Claim::new(
            NodeId::from_raw(n),
            RevisionId::legacy(1),
            SpaceId(1),
            Kind::new("member"),
        )])
    }

    fn id(local: u64) -> PageKey {
        (BlockId { shard: 0, local }, 0)
    }

    fn bytes(claims: &[Claim]) -> u64 {
        claims.iter().map(approx_claim_bytes).sum::<u64>() + std::mem::size_of_val(claims) as u64
    }

    #[test]
    fn evicts_least_recently_used_past_the_budget() {
        let one = bytes(&block(1));
        let cache = BlockCache::new(Some(one * 2));
        cache.insert(id(1), block(1));
        cache.insert(id(2), block(2));
        assert!(cache.get(id(1)).is_some());
        cache.insert(id(3), block(3));
        assert!(cache.get(id(2)).is_none(), "2 was least recently used");
        assert!(cache.get(id(1)).is_some());
        assert!(cache.get(id(3)).is_some());
        let stats = cache.stats();
        assert_eq!(stats.evictions, 1);
        assert_eq!(stats.resident_pages, 2);
        assert!(stats.resident_bytes <= one * 2);
    }

    #[test]
    fn a_held_block_outlives_its_eviction() {
        let cache = BlockCache::new(Some(0));
        let held = block(1);
        cache.insert(id(1), Arc::clone(&held));
        assert!(cache.get(id(1)).is_none());
        assert_eq!(held.len(), 1);
    }
}
