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
use crate::session::{DurableIntent, SessionWatermarks, VersionVector, WriteSession};
use crate::session_wal_store::SessionWalStore;
use crate::snapshot::Snapshot;
use crate::snapshot_store;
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
        let admitted = claims.clone();
        let mut by_shard: BTreeMap<usize, Vec<Claim>> = BTreeMap::new();
        for claim in claims {
            by_shard
                .entry(shard_index(claim.id(), self.shards.len()))
                .or_default()
                .push(claim);
        }
        for (index, batch) in by_shard {
            self.shards[index].enqueue_batch(batch)?;
            self.shards[index].sync()?;
        }
        self.note_indexed(&admitted)?;
        Ok(())
    }

    pub fn claims_for(&self, id: NodeId) -> Vec<Claim> {
        let mut out = Vec::new();
        for shard in &self.shards {
            out.extend(shard.claims_for(id));
        }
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
        self.query(scope)
            .into_iter()
            .filter(|claim| {
                snapshot
                    .vector
                    .get(claim.session())
                    .is_some_and(|ceiling| claim.revision() <= ceiling)
            })
            .collect()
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
        let mut by_shard: BTreeMap<usize, Vec<Claim>> = BTreeMap::new();
        for claim in &claims {
            by_shard
                .entry(shard_index(claim.id(), self.shards.len()))
                .or_default()
                .push(claim.clone());
        }
        for (index, batch) in by_shard {
            self.shards[index].enqueue_batch(batch)?;
            self.shards[index].sync()?;
        }
        self.note_indexed(&claims)?;
        for claim in &claims {
            session.retire(claim.revision());
        }
        if let Some(last) = claims.last() {
            session.note_committed(last.revision())?;
        }
        Ok(IntentCommitOutcome {
            checkpoint,
            collisions,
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
        let index = shard_index(claim.id(), self.shards.len());
        let applied = self.shards[index]
            .enqueue_batch(vec![claim])
            .and_then(|_| self.shards[index].sync());
        if let Err(err) = applied {
            self.watermarks.retire_failed(revision, err.to_string());
            return Err(err.into());
        }
        self.watermarks.retire(revision);
        self.watermarks.note_legacy_revision(revision)?;
        self.note_indexed(&[indexed])?;
        Ok(revision)
    }

    fn note_indexed(&self, claims: &[Claim]) -> Result<(), EngineError> {
        self.indexes.admit(claims);
        Ok(())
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

    pub fn query(&self, scope: SpaceId) -> Vec<Claim> {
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
    /// session high-water. Embedded replication is certified by policy.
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
        self.db
            .query(scope)
            .into_iter()
            .filter(|claim| self.visible(claim))
            .collect()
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
