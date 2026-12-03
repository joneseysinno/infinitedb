//! Per-shard I/O thread tuning.
//!
//! Transplanted from 0.4.1 `engine/io_thread.rs` without Hilbert shard fields.
//! The queue these numbers size is `hash(NodeId) mod N`, one channel per shard.

use std::time::Duration;

#[derive(Debug, Clone)]
pub struct IoThreadConfig {
    pub direct_write_timeout: Duration,
    pub hot_segment_seal_threshold: usize,
    pub hot_segment_seal_bytes: usize,
    pub write_queue_capacity: usize,
    pub wal_group_commit_interval: Duration,
}

impl Default for IoThreadConfig {
    fn default() -> Self {
        Self {
            direct_write_timeout: Duration::from_millis(2),
            hot_segment_seal_threshold: 65_536,
            hot_segment_seal_bytes: 8 * 1024 * 1024,
            write_queue_capacity: 4096,
            wal_group_commit_interval: Duration::from_millis(1),
        }
    }
}

/// Counters aggregated across shard I/O threads.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct IoStats {
    pub queue_depth: usize,
    pub direct_writes: u64,
    pub staging_wal_frames: usize,
    pub fast_path_seal_success: u64,
    pub fast_path_seal_timeout: u64,
    pub fast_path_wal_fallback: u64,
}
