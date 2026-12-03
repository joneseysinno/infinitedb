//! Per-subscriber completeness. Register on submit, retire on apply.
//! The watermark is the predecessor of the lowest outstanding revision.

use std::collections::{BTreeMap, BTreeSet, VecDeque};
use std::sync::{Arc, Mutex};

use crate::hlc::{GLOBAL_SESSION, SessionId};
use crate::ids::RevisionId;
use crate::lock_audit::unwrap_lock;
use crate::session::VersionVector;

const MAX_FAILED_RECORDS: usize = 64;

#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct FailedDerivation {
    pub revision: RevisionId,
    pub error: String,
}

#[derive(Debug)]
struct State {
    outstanding: BTreeSet<RevisionId>,
    registered_high: RevisionId,
    failed: VecDeque<FailedDerivation>,
}

fn compute_complete(state: &State) -> RevisionId {
    if state.outstanding.is_empty() {
        state.registered_high
    } else {
        state
            .outstanding
            .iter()
            .next()
            .copied()
            .unwrap_or(RevisionId::ZERO)
            .predecessor()
    }
}

#[derive(Debug)]
pub(crate) struct DerivationWatermark {
    state: Mutex<State>,
}

impl DerivationWatermark {
    pub(crate) fn new(initial: RevisionId) -> Self {
        Self {
            state: Mutex::new(State {
                outstanding: BTreeSet::new(),
                registered_high: initial,
                failed: VecDeque::new(),
            }),
        }
    }

    pub(crate) fn register(&self, revision: RevisionId) {
        let mut state = unwrap_lock(&self.state);
        state.outstanding.insert(revision);
        if revision > state.registered_high {
            state.registered_high = revision;
        }
    }

    pub(crate) fn retire(&self, revision: RevisionId) {
        unwrap_lock(&self.state).outstanding.remove(&revision);
    }

    pub(crate) fn record_failure(&self, revision: RevisionId, error: impl Into<String>) {
        let mut state = unwrap_lock(&self.state);
        if state.failed.len() >= MAX_FAILED_RECORDS {
            state.failed.pop_front();
        }
        state.failed.push_back(FailedDerivation {
            revision,
            error: error.into(),
        });
    }

    pub(crate) fn get(&self) -> RevisionId {
        compute_complete(&unwrap_lock(&self.state))
    }

    pub(crate) fn failed_derivations(&self) -> Vec<FailedDerivation> {
        unwrap_lock(&self.state).failed.iter().cloned().collect()
    }

    pub(crate) fn outstanding_count(&self) -> usize {
        unwrap_lock(&self.state).outstanding.len()
    }
}

#[derive(Debug)]
pub(crate) struct DerivationSessionWatermark {
    sessions: Mutex<BTreeMap<u32, Arc<DerivationWatermark>>>,
}

impl DerivationSessionWatermark {
    pub(crate) fn new(initial: RevisionId) -> Self {
        let mut map = BTreeMap::new();
        map.insert(GLOBAL_SESSION, Arc::new(DerivationWatermark::new(initial)));
        Self {
            sessions: Mutex::new(map),
        }
    }

    fn ensure(&self, session: SessionId) -> Arc<DerivationWatermark> {
        let mut map = unwrap_lock(&self.sessions);
        map.entry(session.0)
            .or_insert_with(|| Arc::new(DerivationWatermark::new(RevisionId::ZERO)))
            .clone()
    }

    pub(crate) fn register(&self, session: SessionId, revision: RevisionId) {
        self.ensure(session).register(revision);
    }

    pub(crate) fn retire(&self, session: SessionId, revision: RevisionId) {
        self.ensure(session).retire(revision);
    }

    pub(crate) fn record_failure(&self, session: SessionId, revision: RevisionId, error: &str) {
        let watermark = self.ensure(session);
        watermark.record_failure(revision, error);
        let _ = watermark.failed_derivations();
    }

    pub(crate) fn get(&self, session: SessionId) -> RevisionId {
        unwrap_lock(&self.sessions)
            .get(&session.0)
            .map(|wm| wm.get())
            .unwrap_or(RevisionId::ZERO)
    }

    pub(crate) fn capture_vector(&self) -> VersionVector {
        VersionVector(
            unwrap_lock(&self.sessions)
                .iter()
                .map(|(&sid, wm)| (SessionId(sid), wm.get()))
                .collect(),
        )
    }

    pub(crate) fn total_outstanding(&self) -> usize {
        unwrap_lock(&self.sessions)
            .values()
            .map(|wm| wm.outstanding_count())
            .sum()
    }

    pub(crate) fn lag_for_session(&self, session: SessionId, head: RevisionId) -> u64 {
        let complete = self.get(session);
        let outstanding = unwrap_lock(&self.sessions)
            .get(&session.0)
            .map(|wm| wm.outstanding_count())
            .unwrap_or(0) as u64;
        if head <= complete {
            return outstanding;
        }
        if head.session() == session.0 {
            return outstanding.saturating_add(u64::from(
                head.sequence().saturating_sub(complete.sequence()),
            ));
        }
        outstanding
    }
}

#[derive(Debug)]
struct SubscriberWatermark {
    #[allow(dead_code)]
    id: &'static str,
    watermark: DerivationSessionWatermark,
}

#[derive(Debug)]
pub(crate) struct WatermarkRegistry {
    subscribers: Mutex<Vec<SubscriberWatermark>>,
}

impl WatermarkRegistry {
    pub(crate) fn new() -> Self {
        Self {
            subscribers: Mutex::new(Vec::new()),
        }
    }

    pub(crate) fn register(&self, id: &'static str, initial: RevisionId) {
        unwrap_lock(&self.subscribers).push(SubscriberWatermark {
            id,
            watermark: DerivationSessionWatermark::new(initial),
        });
    }

    pub(crate) fn register_for_session(&self, session: SessionId, revision: RevisionId) {
        for sub in unwrap_lock(&self.subscribers).iter() {
            sub.watermark.register(session, revision);
        }
    }

    pub(crate) fn retire_for_session(&self, session: SessionId, revision: RevisionId) {
        for sub in unwrap_lock(&self.subscribers).iter() {
            sub.watermark.retire(session, revision);
        }
    }

    pub(crate) fn record_failure(&self, session: SessionId, revision: RevisionId, error: &str) {
        for sub in unwrap_lock(&self.subscribers).iter() {
            sub.watermark.record_failure(session, revision, error);
        }
    }

    pub(crate) fn min_vector(&self) -> VersionVector {
        let mut merged = BTreeMap::new();
        for sub in unwrap_lock(&self.subscribers).iter() {
            for (session, rev) in sub.watermark.capture_vector().0 {
                merged
                    .entry(session)
                    .and_modify(|current: &mut RevisionId| *current = (*current).min(rev))
                    .or_insert(rev);
            }
        }
        VersionVector(merged)
    }

    pub(crate) fn lag_for_session(&self, session: SessionId, head: RevisionId) -> u64 {
        unwrap_lock(&self.subscribers)
            .iter()
            .map(|sub| sub.watermark.lag_for_session(session, head))
            .max()
            .unwrap_or(0)
    }

    pub(crate) fn total_outstanding(&self) -> usize {
        unwrap_lock(&self.subscribers)
            .iter()
            .map(|sub| sub.watermark.total_outstanding())
            .sum()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::hlc::HlcStamp;

    #[test]
    fn complete_waits_on_an_outstanding_gap() {
        let wm = DerivationWatermark::new(RevisionId::ZERO);
        wm.register(RevisionId::legacy(1));
        wm.register(RevisionId::legacy(2));
        wm.register(RevisionId::legacy(3));
        wm.retire(RevisionId::legacy(1));
        wm.retire(RevisionId::legacy(3));
        assert_eq!(wm.get(), RevisionId::legacy(1));
        wm.retire(RevisionId::legacy(2));
        assert_eq!(wm.get(), RevisionId::legacy(3));
    }

    #[test]
    fn an_out_of_order_retire_does_not_skip_the_gap() {
        let wm = DerivationWatermark::new(RevisionId::ZERO);
        wm.register(RevisionId::legacy(1));
        wm.register(RevisionId::legacy(2));
        wm.retire(RevisionId::legacy(2));
        assert_eq!(wm.get(), RevisionId::ZERO);
    }

    #[test]
    fn a_failure_blocks_advancement() {
        let wm = DerivationWatermark::new(RevisionId::ZERO);
        wm.register(RevisionId::legacy(1));
        wm.register(RevisionId::legacy(2));
        wm.retire(RevisionId::legacy(1));
        wm.record_failure(RevisionId::legacy(2), "sink error");
        assert_eq!(wm.get(), RevisionId::legacy(1));
        assert_eq!(wm.failed_derivations().len(), 1);
    }

    #[test]
    fn sessions_advance_independently() {
        let wm = DerivationSessionWatermark::new(RevisionId::ZERO);
        let s1 = SessionId(1);
        let s2 = SessionId(2);
        let r1a = RevisionId::from_stamp(HlcStamp {
            physical_ms: 1,
            logical: 0,
            session: 1,
            sequence: 1,
        });
        let r2a = RevisionId::from_stamp(HlcStamp {
            physical_ms: 1,
            logical: 0,
            session: 2,
            sequence: 1,
        });
        wm.register(s1, r1a);
        wm.register(s2, r2a);
        wm.retire(s2, r2a);
        assert_eq!(wm.get(s2), r2a);
        assert_eq!(wm.get(s1), r1a.predecessor());
        wm.retire(s1, r1a);
        assert_eq!(wm.get(s1), r1a);
    }
}
