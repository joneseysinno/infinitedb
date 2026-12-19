//! The claim write path.
//!
//! `assert_claim` validates against one catalog snapshot, appends the writer's
//! session WAL, and stops. `commit_session_intent` publishes to `hash(id) mod N`
//! and to no other shard. Nothing on this path takes a lock shared with writers
//! of unrelated ids.

use std::collections::{BTreeMap, BTreeSet};
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};

use std::time::Duration;

use crate::catalog::{CompactionPolicy, ScopeCatalog};
use crate::claim::Claim;
use crate::collision::{self, IntentCommitOutcome};
use crate::commit_log::{CommitLog, CommitRecord};
use crate::engine_error::EngineError;
use crate::error_record::{ERROR_SCOPE, OperationErrorRecord};
use crate::error_record_codec::{decode_error_record, encode_error_record};
use crate::hlc::SessionId;
use crate::ids::{NodeId, RevisionId, SpaceId};
use crate::index::Indexes;
use crate::intent::IntentOperationKind;
use crate::io_thread::{IoStats, IoThreadConfig};
use crate::kind::{KIND_ERROR, Kind};
use crate::open::{self, OpenOptions};
use crate::replication_gate::ReplicationGatePolicy;
use crate::sealed_cut::{ReadView, SealedCut};
use crate::session::{DurableIntent, SessionWatermarks, VersionVector, WriteSession};
use crate::session_wal_store::SessionWalStore;
use crate::snapshot::Snapshot;
use crate::snapshot_store;
use crate::tags::TagId;
use crate::timed_fast_path::{SessionWriteStats, TimedFastPathPolicy, select_medium};
use crate::validate::validate_claim;
use crate::watermark::RevisionRange;
use crate::write_queue::{ShardQueue, shard_index};

pub struct Database {
    pub(crate) root: PathBuf,
    catalog: ScopeCatalog,
    watermarks: Arc<SessionWatermarks>,
    store: Arc<SessionWalStore>,
    shards: Vec<Arc<ShardQueue>>,
    pub(crate) branches: crate::branch_overlay::BranchStore,
    pub(crate) indexes: Indexes,
    io: IoThreadConfig,
    fast_path: TimedFastPathPolicy,
    stats: SessionWriteStats,
    next_snapshot: AtomicU64,
    fail_sync: Arc<AtomicBool>,
    fail_shard_hold: Arc<AtomicBool>,
    next_hold: AtomicU64,
    commits: CommitLog,
}

pub struct ReadTxn<'a> {
    db: &'a Database,
    vector: VersionVector,
}

impl Database {
    pub fn open(path: impl AsRef<Path>) -> Result<Self, EngineError> {
        Self::open_with(path, OpenOptions::default())
    }

    pub fn open_with(path: impl AsRef<Path>, options: OpenOptions) -> Result<Self, EngineError> {
        let recovered = open::recover(path.as_ref(), options)?;
        let mut shards = Vec::with_capacity(recovered.tails.len());
        for (index, tail) in recovered.tails.into_iter().enumerate() {
            shards.push(ShardQueue::spawn(
                &recovered.root,
                index,
                tail,
                recovered.options.io.write_queue_capacity,
                recovered.options.io.wal_group_commit_interval,
                recovered.options.io.hot_segment_seal_threshold,
                recovered.options.io.hot_segment_seal_bytes,
            )?);
        }
        let branches = crate::branch_overlay::BranchStore::open(&recovered.root)?;
        let commits = CommitLog::open(&recovered.root)?;
        let floor = crate::index::read_floor(&recovered.root);
        let db = Self {
            root: recovered.root,
            catalog: ScopeCatalog::new(),
            watermarks: recovered.watermarks,
            store: recovered.store,
            shards,
            branches,
            indexes: Indexes::empty(),
            io: recovered.options.io,
            fast_path: recovered.options.fast_path,
            stats: SessionWriteStats::default(),
            next_snapshot: AtomicU64::new(recovered.next_snapshot),
            fail_sync: Arc::new(AtomicBool::new(false)),
            fail_shard_hold: Arc::new(AtomicBool::new(false)),
            next_hold: AtomicU64::new(1),
            commits,
        };
        db.rebuild_indexes()?;
        if !floor.0.is_empty() {
            db.set_feed_floor(floor)?;
        }
        Ok(db)
    }

    /// Next `sync_session_wal` returns an I/O error. The spec fault-injection
    /// rows use this; a caller that does not set it sees the real sync.
    pub fn testing_fail_next_sync(&self) {
        self.fail_sync.store(true, Ordering::SeqCst);
    }

    /// Next two-phase shard hold fails after the first shard is written.
    /// Readers still see none of the intent. Reopen replays the checkpoint.
    pub fn testing_fail_next_shard_hold(&self) {
        self.fail_shard_hold.store(true, Ordering::SeqCst);
    }

    pub fn occupancy(&self) -> Vec<usize> {
        self.shards.iter().map(|shard| shard.occupancy()).collect()
    }

    pub fn seal(&self) -> Result<(), EngineError> {
        for shard in &self.shards {
            shard.seal()?;
        }
        Ok(())
    }

    pub fn compact(&self, policy: CompactionPolicy) -> Result<(), EngineError> {
        for shard in &self.shards {
            shard.compact(policy)?;
        }
        Ok(())
    }

    /// Admit claims that already carry revisions, as a branch merge does.
    /// They are not stamped again.
    pub fn merge_claims(&self, claims: Vec<Claim>) -> Result<(), EngineError> {
        let admitted = claims;
        self.publish_intent(&admitted)?;
        let session = admitted.first().map(Claim::session).unwrap_or(SessionId(0));
        let first = admitted
            .iter()
            .map(Claim::revision)
            .min()
            .unwrap_or(RevisionId::ZERO);
        let last = admitted
            .iter()
            .map(Claim::revision)
            .max()
            .unwrap_or(RevisionId::ZERO);
        self.record_commit(session, first, last)?;
        Ok(())
    }

    pub fn claims_for(&self, id: NodeId) -> Vec<Claim> {
        let index = shard_index(id, self.shards.len());
        let mut out = self.shards[index].claims_for(id);
        out.sort_by_key(|claim| claim.revision());
        out
    }

    pub fn capture_snapshot(&self, scopes: BTreeSet<SpaceId>) -> Result<Snapshot, EngineError> {
        let id = self.next_snapshot.fetch_add(1, Ordering::Relaxed);
        let snapshot = Snapshot {
            id,
            vector: self.watermarks.capture_version_vector(),
            scopes,
        };
        snapshot_store::save_snapshot(&self.root, &snapshot)?;
        Ok(snapshot)
    }

    pub fn open_snapshot(&self, id: u64) -> Result<Snapshot, EngineError> {
        Ok(snapshot_store::load_snapshot(&self.root, id)?)
    }

    pub fn query_snapshot(&self, snapshot: &Snapshot, scope: SpaceId) -> Vec<Claim> {
        if !snapshot.admits(scope) {
            return Vec::new();
        }
        self.latest_in_scope(scope, |claim| {
            snapshot
                .vector
                .get(claim.session())
                .is_some_and(|ceiling| claim.revision() <= ceiling)
        })
    }

    pub fn export_claims(&self) -> Vec<Claim> {
        let mut claims = self.all_claims();
        claims.sort_by_key(|claim| (claim.id(), claim.revision()));
        claims
    }

    pub fn catalog(&self) -> &ScopeCatalog {
        &self.catalog
    }

    pub fn io_config(&self) -> &IoThreadConfig {
        &self.io
    }

    /// Seal limits kept for the residence phase. Reading them keeps the
    /// transplanted I/O config honest.
    pub fn seal_limits(&self) -> (usize, usize) {
        (
            self.io.hot_segment_seal_threshold,
            self.io.hot_segment_seal_bytes,
        )
    }

    pub fn io_stats(&self) -> IoStats {
        let snap = self.stats.snapshot();
        IoStats {
            fast_path_seal_success: snap.fast_path_seal_success,
            fast_path_seal_timeout: snap.fast_path_seal_timeout,
            fast_path_wal_fallback: snap.fast_path_wal_fallback,
            ..IoStats::default()
        }
    }

    pub fn open_session(&self) -> Result<WriteSession, EngineError> {
        Ok(WriteSession::open(
            &self.watermarks,
            Arc::clone(&self.store),
        )?)
    }

    pub fn assert_claim(
        &self,
        session: &WriteSession,
        claim: Claim,
    ) -> Result<RevisionId, EngineError> {
        self.append_claim(session, claim, IntentOperationKind::Insert)
    }

    pub(crate) fn append_claim(
        &self,
        session: &WriteSession,
        claim: Claim,
        kind: IntentOperationKind,
    ) -> Result<RevisionId, EngineError> {
        let revision = session.stamp()?;
        let claim = claim.at_revision(revision);
        let snapshot = self.catalog.snapshot();
        if let Err(err) = validate_claim(&claim, &snapshot) {
            session.retire_failed(revision, err.to_string());
            return Err(err.into());
        }
        if let Err(err) = session.append_wal(&claim) {
            session.retire_failed(revision, err.to_string());
            return Err(err.into());
        }
        session.note(claim, kind);
        Ok(revision)
    }

    pub fn sync_session_wal(&self, session: &WriteSession) -> Result<DurableIntent, EngineError> {
        // The WAL fsync is the durability boundary either way. While shard
        // blocks do not exist yet, an enabled fast path records a seal and
        // still publishes through this same sync.
        if self.fail_sync.swap(false, Ordering::SeqCst) {
            return Err(EngineError::Io(std::io::Error::other(
                "injected sync failure",
            )));
        }
        session.sync_wal()?;
        let medium = select_medium(&self.fast_path, self.fast_path.enabled, &self.stats);
        Ok(session.mark_durable(medium))
    }

    pub fn commit_session_intent(
        &self,
        session: &WriteSession,
        durable: &DurableIntent,
    ) -> Result<IntentCommitOutcome, EngineError> {
        let (checkpoint, claims, _medium) = session
            .take_durable_pending(durable)
            .map_err(EngineError::Intent)?;
        session.append_intent(&checkpoint)?;
        session.sync_wal()?;
        let collisions = collision::evaluate_with(&claims, |id| {
            let index = shard_index(id, self.shards.len());
            self.shards[index]
                .claims_for(id)
                .into_iter()
                .map(|claim| (claim.session(), claim.revision()))
                .collect()
        });
        self.publish_intent(&claims)?;
        for claim in &claims {
            session.retire(claim.revision());
        }
        if let Some(last) = claims.last() {
            let through = last.revision();
            session.note_committed(through)?;
            self.store.mark_sealed(session.id(), through)?;
            self.store.mark_collision(session.id(), through)?;
            if self.store.policy() == ReplicationGatePolicy::NotApplicable {
                self.store.mark_replication(session.id(), through)?;
            }
            let first = claims.first().map(Claim::revision).unwrap_or(through);
            self.record_commit(session.id(), first, through)?;
            session.truncate_committed_wal()?;
        }
        Ok(IntentCommitOutcome {
            checkpoint,
            collisions,
            vector: self.watermarks.capture_version_vector(),
        })
    }

    /// Session-0 allocator. One legacy stream, applied directly to its shard.
    pub fn insert_legacy(
        &self,
        scope: SpaceId,
        payload: Vec<u8>,
    ) -> Result<RevisionId, EngineError> {
        let revision = self.watermarks.allocate();
        let claim = Claim::new(NodeId::generate(), revision, scope, Kind::new("member"))
            .with_payload(payload);
        let snapshot = self.catalog.snapshot();
        if let Err(err) = validate_claim(&claim, &snapshot) {
            self.watermarks.retire_failed(revision, err.to_string());
            return Err(err.into());
        }
        let indexed = claim.clone();
        if let Err(err) = self.publish_intent(std::slice::from_ref(&indexed)) {
            self.watermarks.retire_failed(revision, err.to_string());
            return Err(err);
        }
        self.watermarks.retire(revision);
        self.watermarks.note_legacy_revision(revision)?;
        self.record_commit(SessionId(0), revision, revision)?;
        Ok(revision)
    }

    fn note_indexed(&self, claims: &[Claim]) -> Result<(), EngineError> {
        self.indexes.admit(claims);
        self.indexes.wait_caught_up()?;
        Ok(())
    }

    /// Write every shard unpublished, then publish every view together.
    fn publish_intent(&self, claims: &[Claim]) -> Result<(), EngineError> {
        if claims.is_empty() {
            return Ok(());
        }
        let mut by_shard: BTreeMap<usize, Vec<Claim>> = BTreeMap::new();
        for claim in claims {
            by_shard
                .entry(shard_index(claim.id(), self.shards.len()))
                .or_default()
                .push(claim.clone());
        }
        let indexes: Vec<usize> = by_shard.keys().copied().collect();
        let token = self.next_hold.fetch_add(1, Ordering::Relaxed);
        let mut held = Vec::new();
        for (step, index) in indexes.iter().copied().enumerate() {
            let batch = by_shard.remove(&index).unwrap_or_default();
            if let Err(err) = self.shards[index].hold_batch(token, batch) {
                self.abort_held(token, &held);
                return Err(err.into());
            }
            held.push(index);
            if step == 0 && self.fail_shard_hold.swap(false, Ordering::SeqCst) {
                self.abort_held(token, &held);
                return Err(EngineError::Io(std::io::Error::other(
                    "injected shard hold failure",
                )));
            }
        }
        for index in &held {
            if let Err(err) = self.shards[*index].flush_held(token) {
                return Err(err.into());
            }
        }
        for index in &held {
            if let Err(err) = self.shards[*index].publish_held(token) {
                return Err(err.into());
            }
        }
        self.note_indexed(claims)?;
        Ok(())
    }

    fn abort_held(&self, token: u64, held: &[usize]) {
        for index in held {
            let _ = self.shards[*index].abort_held(token);
        }
    }

    fn record_commit(
        &self,
        session: SessionId,
        first: RevisionId,
        last: RevisionId,
    ) -> Result<(), EngineError> {
        let vector = self.watermarks.capture_version_vector();
        self.commits.append(CommitRecord {
            session,
            first,
            last,
            vector,
        })?;
        Ok(())
    }

    pub fn cut_for_revision(
        &self,
        session: SessionId,
        revision: RevisionId,
    ) -> Result<SealedCut, EngineError> {
        let record = self.commits.find(session, revision).ok_or_else(|| {
            EngineError::Intent(format!(
                "no commit published session {} revision {revision}",
                session.0
            ))
        })?;
        Ok(SealedCut::from_vector(record.vector))
    }

    pub fn record_error(
        &self,
        session: &WriteSession,
        record: OperationErrorRecord,
    ) -> Result<NodeId, EngineError> {
        let id = NodeId::generate();
        let claim = Claim::new(id, RevisionId::ZERO, ERROR_SCOPE, Kind::new(KIND_ERROR))
            .with_payload(encode_error_record(&record));
        self.append_claim(session, claim, IntentOperationKind::General)?;
        Ok(id)
    }

    pub fn resolve_error(
        &self,
        session: &WriteSession,
        id: NodeId,
    ) -> Result<RevisionId, EngineError> {
        let claim = Claim::new(id, RevisionId::ZERO, ERROR_SCOPE, Kind::new(KIND_ERROR))
            .with_tombstone(true);
        self.append_claim(session, claim, IntentOperationKind::General)
    }

    /// Latest live revision of each id in `scope`. A tombstone hides the id.
    pub fn query(&self, scope: SpaceId) -> Vec<Claim> {
        self.latest_in_scope(scope, |_| true)
    }

    /// Every non-tombstone revision in `scope`, including superseded ones.
    pub fn query_revisions(&self, scope: SpaceId) -> Vec<Claim> {
        let mut out = Vec::new();
        for shard in &self.shards {
            for claim in shard.snapshot() {
                if claim.scope() == scope && !claim.tombstone() {
                    out.push(claim);
                }
            }
        }
        out.sort_by_key(|claim| (claim.id(), claim.revision()));
        out
    }

    pub fn fetch_latest(&self, id: NodeId, view: ReadView<'_>) -> Option<Claim> {
        let claim = self.latest_admitted(id, view)?;
        if claim.tombstone() { None } else { Some(claim) }
    }

    pub fn revision_count(&self, id: NodeId, view: ReadView<'_>, since_tombstone: bool) -> u64 {
        match view {
            ReadView::Live => {
                let index = shard_index(id, self.shards.len());
                let shard = self.shards[index].view();
                if since_tombstone {
                    shard.since_tombstone.get(&id).copied().unwrap_or(0)
                } else {
                    shard.revision_total.get(&id).copied().unwrap_or(0)
                }
            }
            ReadView::Sealed(cut) => {
                let history: Vec<_> = self
                    .claims_for(id)
                    .into_iter()
                    .filter(|claim| cut.admits(claim))
                    .collect();
                if since_tombstone {
                    history
                        .iter()
                        .rev()
                        .take_while(|claim| !claim.tombstone())
                        .count() as u64
                } else {
                    history.len() as u64
                }
            }
        }
    }

    pub fn live_ids(&self, scope: SpaceId, kind: Option<&Kind>, view: ReadView<'_>) -> Vec<NodeId> {
        let mut ids: Vec<NodeId> = self
            .latest_visible(view)
            .into_iter()
            .filter(|claim| {
                claim.scope() == scope
                    && !claim.tombstone()
                    && kind.is_none_or(|wanted| claim.kind() == wanted)
            })
            .map(|claim| claim.id())
            .collect();
        ids.sort();
        ids.dedup();
        ids
    }

    pub fn find_by_tag(
        &self,
        scope: SpaceId,
        kind: Option<&Kind>,
        tag: TagId,
        value: u64,
        view: ReadView<'_>,
    ) -> Vec<NodeId> {
        match view {
            ReadView::Live => {
                let mut ids = Vec::new();
                for shard in &self.shards {
                    let loaded = shard.view();
                    for (key, set) in loaded.tags.iter() {
                        if key.scope == scope
                            && key.tag == tag
                            && key.value == value
                            && kind.is_none_or(|wanted| &key.kind == wanted)
                        {
                            ids.extend(set.iter().copied());
                        }
                    }
                }
                ids.sort();
                ids.dedup();
                ids
            }
            ReadView::Sealed(_) => self
                .latest_visible(view)
                .into_iter()
                .filter(|claim| {
                    claim.scope() == scope
                        && !claim.tombstone()
                        && kind.is_none_or(|wanted| claim.kind() == wanted)
                        && claim.tags().get(tag) == Some(value)
                })
                .map(|claim| claim.id())
                .collect(),
        }
    }

    /// Revisions of `id` since the last tombstone, oldest first.
    pub fn history(&self, id: NodeId, view: ReadView<'_>) -> Vec<Claim> {
        let mut claims: Vec<Claim> = self
            .claims_for(id)
            .into_iter()
            .filter(|claim| view.admits(claim, |_| true))
            .collect();
        claims.sort_by_key(Claim::revision);
        if let Some(at) = claims.iter().rposition(Claim::tombstone) {
            claims.split_off(at + 1)
        } else {
            claims
        }
    }

    fn latest_in_scope(&self, scope: SpaceId, admit: impl Fn(&Claim) -> bool) -> Vec<Claim> {
        let mut out: Vec<Claim> = self
            .latest_visible_with(&admit)
            .into_iter()
            .filter(|claim| claim.scope() == scope && !claim.tombstone())
            .collect();
        out.sort_by_key(|claim| (claim.id(), claim.revision()));
        out
    }

    fn latest_visible(&self, view: ReadView<'_>) -> Vec<Claim> {
        match view {
            ReadView::Live => self.latest_visible_with(&|_| true),
            ReadView::Sealed(cut) => self.latest_visible_with(&|claim| cut.admits(claim)),
        }
    }

    fn latest_visible_with(&self, admit: &dyn Fn(&Claim) -> bool) -> Vec<Claim> {
        let live_only = true;
        let mut out = Vec::new();
        if live_only {
            // Fast path when every claim is admitted: use the latest map.
            let mut all_live = true;
            let mut probe = Vec::new();
            for shard in &self.shards {
                let view = shard.view();
                for claim in view.latest.values() {
                    if !admit(claim) {
                        all_live = false;
                        break;
                    }
                    probe.push(claim.clone());
                }
                if !all_live {
                    break;
                }
            }
            if all_live {
                return probe;
            }
        }
        let mut ids = std::collections::BTreeSet::new();
        for shard in &self.shards {
            for claim in shard.snapshot() {
                ids.insert(claim.id());
            }
        }
        for id in ids {
            if let Some(claim) = self.latest_admitted_with(id, admit) {
                out.push(claim);
            }
        }
        out
    }

    fn latest_admitted(&self, id: NodeId, view: ReadView<'_>) -> Option<Claim> {
        match view {
            ReadView::Live => {
                let index = shard_index(id, self.shards.len());
                self.shards[index].view().latest.get(&id).cloned()
            }
            ReadView::Sealed(cut) => self.latest_admitted_with(id, &|claim| cut.admits(claim)),
        }
    }

    fn latest_admitted_with(&self, id: NodeId, admit: &dyn Fn(&Claim) -> bool) -> Option<Claim> {
        self.claims_for(id)
            .into_iter()
            .filter(|claim| admit(claim))
            .max_by_key(Claim::revision)
    }

    pub fn query_operation_errors(&self, source: SpaceId) -> Vec<OperationErrorRecord> {
        let mut latest: BTreeMap<NodeId, Claim> = BTreeMap::new();
        for shard in &self.shards {
            for claim in shard.snapshot() {
                if claim.kind().as_str() != KIND_ERROR {
                    continue;
                }
                latest
                    .entry(claim.id())
                    .and_modify(|current| {
                        if claim.revision() > current.revision() {
                            *current = claim.clone();
                        }
                    })
                    .or_insert(claim);
            }
        }
        let mut out = Vec::new();
        for claim in latest.values() {
            if claim.tombstone() {
                continue;
            }
            if let Ok(record) = decode_error_record(claim.payload()) {
                if record.source_space == source {
                    out.push(record);
                }
            }
        }
        out
    }

    pub fn read(&self) -> ReadTxn<'_> {
        ReadTxn {
            db: self,
            vector: self.watermarks.capture_version_vector(),
        }
    }

    pub fn capture_version_vector(&self) -> VersionVector {
        self.watermarks.capture_version_vector()
    }

    pub fn stable_for_session(&self, session: SessionId) -> RevisionId {
        self.watermarks.stable_for(session)
    }

    pub fn stable_revision(&self) -> RevisionId {
        self.watermarks.stable_revision()
    }

    pub fn quarantined_session_wals(&self) -> BTreeMap<u32, String> {
        self.store.quarantined()
    }

    pub fn mark_session_wal_sealed(
        &self,
        session: SessionId,
        through: RevisionId,
    ) -> Result<(), EngineError> {
        Ok(self.store.mark_sealed(session, through)?)
    }

    pub fn mark_session_wal_collision_evaluated_through(
        &self,
        session: SessionId,
        through: RevisionId,
    ) -> Result<(), EngineError> {
        Ok(self.store.mark_collision(session, through)?)
    }

    pub fn mark_session_wal_replication_confirmed_through(
        &self,
        session: SessionId,
        through: RevisionId,
    ) -> Result<(), EngineError> {
        Ok(self.store.mark_replication(session, through)?)
    }

    /// `Ok(false)` until sealed, replication, and collision all cover the
    /// session high-water, or while that session's writer is still open.
    /// Embedded replication is certified by policy. Embedded `commit` records
    /// the sealed and collision marks itself.
    pub fn retire_session_wal(&self, session: SessionId) -> Result<bool, EngineError> {
        Ok(self.store.try_retire(session)?)
    }

    pub fn stamp_span(
        &self,
        session: &WriteSession,
        count: u64,
    ) -> Result<RevisionRange, EngineError> {
        Ok(session.stamp_n(count)?)
    }

    fn all_claims(&self) -> Vec<Claim> {
        self.shards
            .iter()
            .flat_map(|shard| shard.snapshot())
            .collect()
    }
}

impl ReadTxn<'_> {
    pub fn version_vector(&self) -> &VersionVector {
        &self.vector
    }

    pub fn query(&self, scope: SpaceId) -> Vec<Claim> {
        self.db.latest_in_scope(scope, |claim| self.visible(claim))
    }

    pub fn seal(&self, deadline: Duration) -> Result<crate::sealed_cut::SealedCut, EngineError> {
        crate::sealed_cut::seal_vector(self.db, &self.vector, deadline)
    }

    fn visible(&self, claim: &Claim) -> bool {
        self.vector
            .get(claim.session())
            .is_some_and(|ceiling| claim.revision() <= ceiling)
    }
}
