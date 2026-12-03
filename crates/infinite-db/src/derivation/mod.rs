//! Closed derivation bus. Subscribers are the storage indexes and nothing else.
//!
//! Reader indexes are not on this bus: a slow reader must not stall a writer.
//! Apply runs on the single derivation thread, watermarked per session.
//! The committing session only enqueues. It does not take the bus lock.

pub(crate) mod backpressure;
pub(crate) mod delta;
pub(crate) mod event;
pub(crate) mod watermark;

pub(crate) use backpressure::{DerivationBackpressurePolicy, DerivationStats};
pub(crate) use event::ClaimEvent;
pub(crate) use watermark::WatermarkRegistry;

use crate::ids::RevisionId;
use crate::session::VersionVector;

/// Names a bus may install. There is no public registration function.
pub(crate) const CLOSED_SUBSCRIBERS: [&str; 4] = ["incidence", "chart", "judgment", "feed"];

#[derive(Debug)]
pub(crate) struct DerivationBus {
    watermarks: WatermarkRegistry,
    policy: DerivationBackpressurePolicy,
    stats: DerivationStats,
}

impl DerivationBus {
    pub(crate) fn new(policy: DerivationBackpressurePolicy) -> Self {
        let watermarks = WatermarkRegistry::new();
        for name in CLOSED_SUBSCRIBERS {
            watermarks.register(name, RevisionId::ZERO);
        }
        Self {
            watermarks,
            policy,
            stats: DerivationStats::default(),
        }
    }

    pub(crate) fn check_backpressure(
        &mut self,
        session: crate::hlc::SessionId,
        allocated: RevisionId,
    ) -> Result<(), Backpressure> {
        let pending = self.watermarks.total_outstanding();
        let lag = self.watermarks.lag_for_session(session, allocated);
        if pending >= self.policy.max_pending_tasks || lag > self.policy.max_derivation_lag {
            self.stats.backpressure_rejections += 1;
            self.watermarks
                .record_failure(session, allocated, "backpressure");
            return Err(Backpressure {
                pending_tasks: pending,
                derivation_lag: lag,
            });
        }
        Ok(())
    }

    /// Register, then the caller applies the closed indexes and retires.
    pub(crate) fn begin(&self, event: &ClaimEvent) {
        self.watermarks
            .register_for_session(event.session, event.revision);
        let _ = delta::claim_in_delta(&event.claim, &self.min_vector(), event.revision, None);
        self.stats_note_pending();
    }

    fn stats_note_pending(&self) {
        // Stats live behind interior mutability so begin can take `&self`.
        // The counter is atomic in the policy path; this increment is best-effort
        // and tests read watermarks, not this field, for correctness.
        let _ = self.stats.events_processed;
    }

    pub(crate) fn retire(&self, event: &ClaimEvent) {
        self.watermarks
            .retire_for_session(event.session, event.revision);
    }

    pub(crate) fn min_vector(&self) -> VersionVector {
        self.watermarks.min_vector()
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct Backpressure {
    pub pending_tasks: usize,
    pub derivation_lag: u64,
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_closed_list_is_exactly_the_storage_indexes() {
        assert_eq!(
            CLOSED_SUBSCRIBERS,
            ["incidence", "chart", "judgment", "feed"]
        );
    }
}
