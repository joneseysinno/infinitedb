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
//! and the cache only counts the bytes. Databases opened with one
//! [`crate::runtime::EngineRuntime`] can share a budget (D-050-70).

use std::collections::{BTreeMap, HashMap};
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

/// A page of one of the databases that share a pool.
type PoolKey = (u64, PageKey);

#[derive(Default)]
struct State {
    entries: HashMap<PoolKey, Entry>,
    /// Entries by last use, oldest first. Ticks are never reused.
    by_use: BTreeMap<u64, PoolKey>,
    resident: u64,
    tick: u64,
    next_member: u64,
}

impl State {
    fn touch(&mut self, key: PoolKey) -> Option<Arc<[Claim]>> {
        self.tick += 1;
        let entry = self.entries.get_mut(&key)?;
        self.by_use.remove(&entry.used);
        entry.used = self.tick;
        self.by_use.insert(self.tick, key);
        Some(Arc::clone(&entry.claims))
    }

    fn remove(&mut self, key: &PoolKey) {
        if let Some(entry) = self.entries.remove(key) {
            self.by_use.remove(&entry.used);
            self.resident -= entry.bytes;
        }
    }
}

/// The pages of every database that shares one budget (D-050-70).
pub(crate) struct CachePool {
    budget: u64,
    state: Mutex<State>,
}

impl CachePool {
    pub(crate) fn new(budget: u64) -> Self {
        Self {
            budget,
            state: Mutex::new(State::default()),
        }
    }

    pub(crate) fn resident(&self) -> u64 {
        self.state().resident
    }

    fn state(&self) -> std::sync::MutexGuard<'_, State> {
        self.state.lock().expect("block cache lock")
    }
}

/// One database's view of the cache it keeps its pages in: a pool of its
/// own, or one it shares.
pub struct BlockCache {
    /// `None` is unbounded.
    pool: Option<Arc<CachePool>>,
    /// Which pages in the pool are this database's.
    member: u64,
    pinned: AtomicU64,
    hits: AtomicU64,
    misses: AtomicU64,
    /// Evictions this database's inserts caused, whoever's pages went.
    evictions: AtomicU64,
}

impl BlockCache {
    /// `None` is unbounded. `Some(0)` keeps no decoded block past the read
    /// that needed it.
    pub fn new(budget: Option<u64>) -> Self {
        Self::member_of(budget.map(|budget| Arc::new(CachePool::new(budget))))
    }

    pub(crate) fn in_pool(pool: &Arc<CachePool>) -> Self {
        Self::member_of(Some(Arc::clone(pool)))
    }

    fn member_of(pool: Option<Arc<CachePool>>) -> Self {
        let member = pool.as_ref().map_or(0, |pool| {
            let mut state = pool.state();
            state.next_member += 1;
            state.next_member
        });
        Self {
            pool,
            member,
            pinned: AtomicU64::new(0),
            hits: AtomicU64::new(0),
            misses: AtomicU64::new(0),
            evictions: AtomicU64::new(0),
        }
    }

    pub fn is_bounded(&self) -> bool {
        self.pool.is_some()
    }

    /// The bytes and pages are this database's; the budget is the pool's.
    pub fn stats(&self) -> BlockCacheStats {
        let (bytes, pages) = self.pool.as_ref().map_or((0, 0), |pool| {
            let state = pool.state();
            state
                .entries
                .iter()
                .filter(|((member, _), _)| *member == self.member)
                .fold((0, 0), |(bytes, pages), (_, entry)| {
                    (bytes + entry.bytes, pages + 1)
                })
        });
        BlockCacheStats {
            budget_bytes: self.pool.as_ref().map(|pool| pool.budget),
            resident_bytes: bytes + self.pinned.load(Ordering::Relaxed),
            resident_pages: pages,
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
        self.pool.as_ref()?.state().touch((self.member, key))
    }

    /// Cache a page, then evict least recently used pages past the budget.
    /// A page larger than the whole budget is not kept.
    pub fn insert(&self, id: PageKey, claims: Arc<[Claim]>) {
        let Some(pool) = &self.pool else {
            return;
        };
        let bytes = claims.iter().map(approx_claim_bytes).sum::<u64>()
            + (claims.len() * std::mem::size_of::<Claim>()) as u64;
        if bytes > pool.budget {
            return;
        }
        let key = (self.member, id);
        let mut state = pool.state();
        state.remove(&key);
        state.tick += 1;
        let used = state.tick;
        state.entries.insert(
            key,
            Entry {
                claims,
                bytes,
                used,
            },
        );
        state.by_use.insert(used, key);
        state.resident += bytes;
        // The new page fits the budget and is the newest, so it stays.
        while state.resident > pool.budget {
            let Some((_, victim)) = state.by_use.first_key_value() else {
                break;
            };
            let victim = *victim;
            state.remove(&victim);
            self.evictions.fetch_add(1, Ordering::Relaxed);
        }
    }

    /// Drop a page without counting an eviction (its handle pinned it).
    pub fn forget(&self, key: PageKey) {
        if let Some(pool) = &self.pool {
            pool.state().remove(&(self.member, key));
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

impl Drop for BlockCache {
    /// A closed database's pages leave a shared pool at once.
    fn drop(&mut self) {
        let Some(pool) = &self.pool else {
            return;
        };
        let mut state = pool.state();
        let own: Vec<PoolKey> = state
            .entries
            .keys()
            .filter(|(member, _)| *member == self.member)
            .copied()
            .collect();
        for key in own {
            state.remove(&key);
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

    #[test]
    fn databases_in_one_pool_share_its_budget_and_not_their_pages() {
        let one = bytes(&block(1));
        let pool = Arc::new(CachePool::new(one * 2));
        let busy = BlockCache::in_pool(&pool);
        let idle = BlockCache::in_pool(&pool);
        idle.insert(id(1), block(1));
        assert!(busy.get(id(1)).is_none(), "the same block id elsewhere");
        busy.insert(id(1), block(2));
        busy.insert(id(2), block(3));
        assert!(idle.get(id(1)).is_none(), "the idle one made room");
        assert_eq!(busy.stats().resident_pages, 2);
        assert_eq!(pool.resident(), one * 2);
        drop(busy);
        assert_eq!(pool.resident(), 0);
    }
}
