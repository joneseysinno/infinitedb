//! InfiniteDB 0.6 core.
//!
//! A durable, parallel ledger of claims plus their physical residence.
//! Four tiers: claims, the truth layer (frames, judgments, sealed cuts),
//! residence (shards, blocks, session logs), and lenses. Lenses are not stored.
//! Residence, including chart block order, does not change an answer.
//!
//! Not storage: path analysis, the place forest, zoom, hypergraph and bigraph
//! interpretations, composition, and geometric statistics. Those are readers
//! of the claim feed. Replication is batch export and import (`replica`);
//! there is no network sync in this release.
//!
//! Decisions: `SEMANTICS.md`, which is also the in-repo reference for the
//! storage shape (`STORAGE_CONTRACT.md` is not in this repository).

/// Crate version. 0.6.0 is the storage-contract core, F-1 through F-13, and
/// claim codec v3, signatures, replication batches and compressed blocks. 0.6.1
/// adds cheap cuts, feed cursors and scope commits, F-14 through F-16. 0.7.0
/// adds branches that read like cuts, commit notes, filtered feeds and shared
/// runtimes, F-17 through F-23, and encryption and saved catalogues. 0.8.0 adds
/// what a server needs: a lock on the folder and backups of an open database.
pub const VERSION: &str = env!("CARGO_PKG_VERSION");

pub mod adapter;
pub mod backup;
pub mod block;
pub mod block_cache;
pub mod block_codec;
pub mod branch;
pub mod branch_overlay;
pub mod catalog;
pub mod checkpoint;
pub mod claim;
pub mod claim_codec;
pub mod claim_order;
pub mod collision;
pub mod commit_backfill;
pub mod commit_log;
pub mod commit_note;
pub mod compaction;
pub mod computation;
pub mod copy;
pub mod db;
pub mod durability;
pub mod encryption;
pub mod engine_error;
pub mod error_kind_catalog;
pub mod error_record;
pub mod error_record_codec;
pub mod feed;
mod folder_lock;
pub mod format;
pub mod frame;
pub mod frame_codec;
pub mod frame_engine;
pub mod frame_query;
pub(crate) mod fsio;
pub mod gc;
pub mod group_commit;
pub mod hlc;
pub mod hlc_clock;
pub mod ids;
pub mod import;
pub mod index;
pub mod index_recipe;
pub mod ingest;
pub mod intent;
pub mod io_thread;
pub mod judgment;
pub mod judgment_codec;
pub mod kind;
pub mod kind_catalog;
pub mod kind_definition;
pub mod live_tail;
pub mod lock_audit;
pub mod merge;
pub mod open;
pub mod options;
mod packed_revision;
pub(crate) mod parallel;
pub mod persisted_counters;
pub mod presence;
pub mod provenance;
pub mod replica;
pub mod replication_gate;
pub mod reshard;
pub mod revision_codec;
pub mod routing;
pub mod runtime;
pub(crate) mod saved;
pub mod scope_commit;
mod seal_pool;
mod sealed;
pub mod sealed_cut;
pub mod session;
pub mod session_wal;
pub mod session_wal_store;
pub mod shard;
pub mod shard_log;
pub mod shard_view;
pub(crate) mod sidecar;
pub mod signature;
pub mod snapshot;
pub mod snapshot_store;
pub mod staleness;
pub mod staleness_closure;
pub mod storage_error;
pub mod tags;
pub(crate) mod task_pool;
pub mod timed_fast_path;
pub mod traversal;
pub mod validate;
/// The 0.5 name of [`presence`].
#[deprecated(note = "renamed to presence (D-050-38)")]
pub mod void {
    #[allow(deprecated)]
    pub use crate::presence::*;
}
pub mod watermark;
pub mod write;
pub mod write_queue;

pub(crate) mod derivation;

#[cfg(feature = "server")]
pub mod server;

#[cfg(feature = "reader-sdk")]
pub mod reader_sdk;

pub use backup::BackupReport;
pub use branch::{Branch, BranchId};
pub use branch_overlay::{BranchRepair, BranchSession, BranchView};
pub use claim::Claim;
pub use claim_order::ClaimOrder;
pub use collision::{CollisionEvaluation, IntentCommitOutcome};
pub use commit_backfill::{CommitSpan, UnrecordedClaim};
pub use commit_note::{CommitNote, NOTE_SCOPE, StoredNote};
pub use db::InfiniteDb;
pub use engine_error::EngineError;
pub use error_record::{
    ERROR_SCOPE, ErrorKind, ErrorRecordEntry, OperationErrorRecord, OperationRevisionRange,
};
pub use feed::{FeedError, FeedFilter, FeedStream};
pub use frame::{AssertionScope, FrameDefinition, OverlayPolicy};
pub use frame_engine::ResolvedClaim;
pub use hlc::{GLOBAL_SESSION, HlcStamp, SessionId};
pub use ids::{NodeId, RevisionId, SpaceId};
pub use index::IndexRuns;
pub use index::MAX_INDEX_PARTITIONS;
pub use ingest::{IngestOptions, IngestReport};
pub use intent::{IntentCheckpoint, IntentOperationKind};
pub use judgment::{ArbiterId, JudgmentRecord, JudgmentVerdict, RESERVED_ARBITER_ID_THRESHOLD};
pub use kind::Kind;
pub use lock_audit::{local_acquisitions, reset_lock_audit, shared_acquisitions};
pub use options::{OpenOptions, ReverseIndex};
#[allow(deprecated)]
pub use presence::VoidOr;
pub use presence::{Presence, SilencePolicy, SilentOr, SilentState, Standing};
pub use provenance::FrameId;
pub use runtime::{EngineRuntime, RuntimeOptions};
pub use scope_commit::ScopeCommit;
pub use sealed::{DbRoot, Root};
pub use sealed_cut::{ReadView, SealedCut};
pub use session::{DurableIntent, VersionVector, WriteSession};
pub use session_wal::{SessionWalFrame, SessionWalReader};
pub use snapshot::Snapshot;
pub use storage_error::StorageError;
pub use tags::{TagId, TagSet};
pub use traversal::{TraversalArrival, TraversalDirection, TraversalMode, TraversalSpec};
pub use validate::encode_place_lanes;
pub use write::IndexStatus;
pub use write::{CommitStage, Database, LiveView, ReadTxn, SpaceReport};

#[cfg(feature = "server")]
pub use server::{
    AccessLevel, ApiError, AuthToken, Request, RequestExecutor, Response, Server, ServerConfig,
    Session, SpaceGrant, SubmitError, TokenAuth, TokenError, admin_grants, client_roundtrip,
};

#[cfg(test)]
mod tests {
    #[test]
    fn crate_version_is_0_8_0() {
        assert_eq!(crate::VERSION, "0.8.0");
    }
}
