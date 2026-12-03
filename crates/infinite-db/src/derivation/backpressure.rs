//! Thresholds for the closed bus. A full outstanding set rejects a new submit.
//! Readers never appear here, so a stalled reader cannot trip this.

#[derive(Debug, Clone)]
pub(crate) struct DerivationBackpressurePolicy {
    pub max_pending_tasks: usize,
    pub max_derivation_lag: u64,
}

impl Default for DerivationBackpressurePolicy {
    fn default() -> Self {
        Self {
            max_pending_tasks: 10_000,
            max_derivation_lag: 50_000,
        }
    }
}

#[derive(Debug, Clone, Default)]
pub(crate) struct DerivationStats {
    pub events_processed: u64,
    pub backpressure_rejections: u64,
}
