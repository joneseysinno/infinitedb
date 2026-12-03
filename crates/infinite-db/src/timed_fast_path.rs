//! Timed fast-path policy and session-write counters.
//!
//! Transplanted from 0.4.1 `engine/timed_fast_path.rs`. The default is off:
//! durability is the session WAL. When the policy is on, a failed fast seal
//! falls back to that WAL and the counters record which path ran.

use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Duration;

use crate::io_thread::IoThreadConfig;

#[derive(Debug, Clone)]
pub struct TimedFastPathPolicy {
    pub enabled: bool,
    pub direct_seal_deadline: Duration,
}

impl TimedFastPathPolicy {
    pub fn from_io_config(io: &IoThreadConfig) -> Self {
        Self {
            enabled: false,
            direct_seal_deadline: io.direct_write_timeout,
        }
    }

    pub fn enabled_with_deadline(deadline: Duration) -> Self {
        Self {
            enabled: true,
            direct_seal_deadline: deadline,
        }
    }
}

impl Default for TimedFastPathPolicy {
    fn default() -> Self {
        Self::from_io_config(&IoThreadConfig::default())
    }
}

/// Where the pending intent group was made durable.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum DurabilityMedium {
    SessionWal,
    FastSegment,
}

#[derive(Debug, Default)]
pub struct SessionWriteStats {
    fast_path_seal_success: AtomicU64,
    fast_path_seal_timeout: AtomicU64,
    fast_path_wal_fallback: AtomicU64,
}

impl SessionWriteStats {
    pub fn record_fast_seal_success(&self) {
        self.fast_path_seal_success.fetch_add(1, Ordering::Relaxed);
    }

    pub fn record_fast_seal_timeout(&self) {
        self.fast_path_seal_timeout.fetch_add(1, Ordering::Relaxed);
    }

    pub fn record_wal_fallback(&self) {
        self.fast_path_wal_fallback.fetch_add(1, Ordering::Relaxed);
    }

    pub fn snapshot(&self) -> SessionWriteStatsSnapshot {
        SessionWriteStatsSnapshot {
            fast_path_seal_success: self.fast_path_seal_success.load(Ordering::Relaxed),
            fast_path_seal_timeout: self.fast_path_seal_timeout.load(Ordering::Relaxed),
            fast_path_wal_fallback: self.fast_path_wal_fallback.load(Ordering::Relaxed),
        }
    }
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct SessionWriteStatsSnapshot {
    pub fast_path_seal_success: u64,
    pub fast_path_seal_timeout: u64,
    pub fast_path_wal_fallback: u64,
}

/// Choose a medium. A disabled policy never leaves the session WAL.
///
/// `sealed_in_time` is the fast segment's answer. On a miss the WAL is the
/// fallback and both the timeout and the fallback counters move.
pub fn select_medium(
    policy: &TimedFastPathPolicy,
    sealed_in_time: bool,
    stats: &SessionWriteStats,
) -> DurabilityMedium {
    if !policy.enabled {
        return DurabilityMedium::SessionWal;
    }
    if sealed_in_time {
        stats.record_fast_seal_success();
        DurabilityMedium::FastSegment
    } else {
        stats.record_fast_seal_timeout();
        stats.record_wal_fallback();
        DurabilityMedium::SessionWal
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn default_policy_stays_on_the_session_wal() {
        let stats = SessionWriteStats::default();
        let medium = select_medium(&TimedFastPathPolicy::default(), true, &stats);
        assert_eq!(medium, DurabilityMedium::SessionWal);
        assert_eq!(stats.snapshot(), SessionWriteStatsSnapshot::default());
    }

    #[test]
    fn missed_deadline_falls_back_and_is_counted() {
        let stats = SessionWriteStats::default();
        let policy = TimedFastPathPolicy::enabled_with_deadline(Duration::from_millis(2));
        let medium = select_medium(&policy, false, &stats);
        assert_eq!(medium, DurabilityMedium::SessionWal);
        let snap = stats.snapshot();
        assert_eq!(snap.fast_path_seal_timeout, 1);
        assert_eq!(snap.fast_path_wal_fallback, 1);
        assert_eq!(snap.fast_path_seal_success, 0);
    }

    #[test]
    fn seal_inside_the_deadline_uses_the_fast_segment() {
        let stats = SessionWriteStats::default();
        let policy = TimedFastPathPolicy::enabled_with_deadline(Duration::from_millis(2));
        assert_eq!(
            select_medium(&policy, true, &stats),
            DurabilityMedium::FastSegment
        );
        assert_eq!(stats.snapshot().fast_path_seal_success, 1);
    }
}
