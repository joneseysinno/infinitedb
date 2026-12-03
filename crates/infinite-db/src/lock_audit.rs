//! Debug accounting for INV-WRITE-LOCAL.
//!
//! A claim write may take its session WAL lock and the mutex inside its shard
//! queue. Anything else is a shared acquisition and increments the counter the
//! lock-gate test reads.

use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Mutex, MutexGuard, RwLock, RwLockReadGuard, RwLockWriteGuard};

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum LockSite {
    SessionWal,
    ShardQueue,
    Shared,
}

pub static SHARED_ACQUISITIONS: AtomicU64 = AtomicU64::new(0);
pub static LOCAL_ACQUISITIONS: AtomicU64 = AtomicU64::new(0);

pub fn note_lock(site: LockSite) {
    match site {
        LockSite::Shared => {
            SHARED_ACQUISITIONS.fetch_add(1, Ordering::Relaxed);
        }
        LockSite::SessionWal | LockSite::ShardQueue => {
            LOCAL_ACQUISITIONS.fetch_add(1, Ordering::Relaxed);
        }
    }
}

pub fn shared_acquisitions() -> u64 {
    SHARED_ACQUISITIONS.load(Ordering::Relaxed)
}

pub fn local_acquisitions() -> u64 {
    LOCAL_ACQUISITIONS.load(Ordering::Relaxed)
}

pub fn reset_lock_audit() {
    SHARED_ACQUISITIONS.store(0, Ordering::Relaxed);
    LOCAL_ACQUISITIONS.store(0, Ordering::Relaxed);
}

pub(crate) fn unwrap_lock<T>(mutex: &Mutex<T>) -> MutexGuard<'_, T> {
    mutex.lock().unwrap_or_else(|poison| poison.into_inner())
}

pub(crate) fn unwrap_read<T>(lock: &RwLock<T>) -> RwLockReadGuard<'_, T> {
    lock.read().unwrap_or_else(|poison| poison.into_inner())
}

pub(crate) fn unwrap_write<T>(lock: &RwLock<T>) -> RwLockWriteGuard<'_, T> {
    lock.write().unwrap_or_else(|poison| poison.into_inner())
}
