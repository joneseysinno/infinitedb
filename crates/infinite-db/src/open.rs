//! Recovery on open.
//!
//! Per session, committed frames replay in WAL order. A run closed by an
//! intent checkpoint is admitted. A durable tail with no checkpoint is an
//! interrupted intent: it is not admitted, and one error claim records
//! `InterruptedSessionIntent`. Missing shard claims and a lagging
//! `commits.bin` are written from the WAL before those logs are truncated.
//! A corrupt file is quarantined and does not block the rest of open.
//! Checksums and the committed-length header are the same gates as 0.4.1.

use crate::encryption;
use crate::sealed::{DbRoot, Root};
use std::collections::{BTreeMap, HashSet};

use crate::hlc::GLOBAL_SESSION;
use std::fs;
use std::path::Path;
use std::sync::Arc;

use crate::block_cache::BlockCache;
use crate::block_codec::{Key, ShardBlocks, load_blocks};
use crate::claim::Claim;
use crate::commit_log::{self, CommitRecord};
use crate::engine_error::EngineError;
use crate::error_record::{
    ERROR_SCOPE, ErrorKind, ErrorRecordEntry, OperationErrorRecord, OperationRevisionRange,
};
use crate::error_record_codec::encode_error_record;
use crate::format::{self, FORMAT_VERSION_V6, FORMAT_VERSION_V11};
use crate::hlc::SessionId;
use crate::ids::{NodeId, RevisionId};
use crate::intent::IntentCheckpoint;
use crate::io_thread::IoThreadConfig;
use crate::parallel;
use crate::replication_gate::ReplicationGatePolicy;
use crate::routing::{self, Router};
use crate::session::SessionWatermarks;
use crate::session_wal::{
    HEADER_LEN, SessionWalFrame, SessionWalReader, SessionWalWriter, list_session_wal_ids, wal_path,
};
use crate::session_wal_store::SessionWalStore;
use crate::shard_log::{self, LogFormat, ShardLog, shard_path};
use crate::snapshot_store;
use crate::storage_error::StorageError;
use crate::timed_fast_path::TimedFastPathPolicy;

#[derive(Debug, Clone)]
pub struct OpenOptions {
    /// The base shard count, fixed when the database is created and recorded
    /// in `meta/shard_count.bin`. Opening with a different count fails with
    /// `StorageError::ShardCountMismatch` (D-050-29). Shards can split
    /// later (D-050-48), so the live count can be higher. Zero means one.
    pub shard_count: usize,
    pub replication: ReplicationGatePolicy,
    pub io: IoThreadConfig,
    pub fast_path: TimedFastPathPolicy,
    /// Embedded commits between checkpoints. Zero means checkpoint only on
    /// seal, compact, close, and drop.
    pub checkpoint_commits: u64,
    /// Adaptive pacing for count-triggered checkpoints (D-050-49): the
    /// largest share of wall time they may take, measured from the last
    /// checkpoint's cost. `Some(0.05)` (the default) lets a checkpoint that
    /// took 2 ms run at most every 40 ms, however small the commits.
    /// `None` checkpoints on the count alone, as before.
    pub checkpoint_overhead: Option<f64>,
    /// Allotted bytes for the whole database directory, for embedded
    /// targets. `None` (the default) means unbounded. Once used bytes reach
    /// it, commits fail with `EngineError::CapacityFull` (D-050-44).
    pub capacity_bytes: Option<u64>,
    /// Which kinds get reverse-indexed (node → claims) rows. Not stored:
    /// the index is rebuilt under this policy at every open (D-050-46).
    pub reverse_index: crate::options::ReverseIndex,
    /// Bytes of decoded sealed blocks to keep in memory, shared by every
    /// shard. Past it, the least recently used blocks leave memory and are
    /// decoded from their files again when read (D-050-51). `None` (the
    /// default) keeps every block decoded, as before. Not stored.
    pub block_cache_bytes: Option<u64>,
    /// Incidence partitions to derive into, each on its own thread. Zero
    /// (the default) means one per available CPU. Clamped to
    /// `1..=MAX_INDEX_PARTITIONS` (64). Not stored and independent of
    /// `shard_count`: the index is rebuilt at every open (D-050-47).
    pub index_partitions: usize,
    /// Durability window (D-050-52), embedded mode only. `Some(d)`: a
    /// commit is visible when it returns and durable within about `d`; a
    /// crash loses at most the commits of the last window, always as a
    /// prefix in commit order. `Database::flush_durable` waits for it.
    /// `None` (the default): durable when the commit returns, as before.
    /// Ignored outside embedded mode.
    pub durability_window: Option<std::time::Duration>,
    /// Threads that run the shards' I/O (D-050-55). Zero (the default)
    /// means one per available CPU, and at least one per shard the database
    /// opened with. Shards share them, so splitting a shard adds no thread.
    /// Not stored.
    pub io_threads: usize,
    /// Memory the database may use for data it can drop and read again
    /// (D-050-55). `Some(b)` gives half of `b` to the block cache, unless
    /// `block_cache_bytes` names its own size, and a quarter to claims in
    /// flight in [`crate::write::Database::ingest`], and an eighth to
    /// incidence rows held in memory (D-050-58), unless
    /// `index_memory_bytes` names its own size. `None` (the default) keeps
    /// the old behaviour. Not stored.
    pub memory_budget: Option<u64>,
    /// Memory the incidence index may hold in rows before it writes the
    /// older ones to sorted run files under `index_runs/` (D-050-58). Split
    /// evenly across the index partitions. `None` (the default) uses an
    /// eighth of `memory_budget`, or keeps every row in memory when that is
    /// unset too. Not stored: runs are rebuilt at every open.
    pub index_memory_bytes: Option<u64>,
    /// Which spellings are system kinds (D-050-61), fixed when the database
    /// is created and recorded in `meta/system_kinds.bin`. `None` (the
    /// default) takes what the database recorded, or
    /// `SystemKindNames::BareAndPrefixed` for a new one. `Some` that
    /// differs from the record fails with
    /// `StorageError::SystemKindNamesMismatch`.
    pub system_kind_names: Option<crate::kind::SystemKindNames>,
    /// Write blocks as LZ4-compressed pages (D-050-63, claim format audit
    /// CF6): about half the bytes on disk, the claim bytes inside
    /// unchanged. `None` (the default) compresses in a new database and
    /// keeps an existing one as it is. `Some(true)` turns it on for an
    /// existing database, which moves it to format 9 so older builds no
    /// longer open it. `Some(false)` creates a database with plain blocks;
    /// once a database compresses, it keeps compressing.
    pub block_compression: Option<bool>,
    /// Checksum every record of the shards' tail logs and the small state
    /// files, so that damage is reported and not read as data (D-050-76).
    /// `None` (the default): a new database does, an existing one stays as
    /// it is. `Some(true)` rewrites an existing database's logs once, at
    /// this open, and moves it to format 10, which builds before 0.7.0
    /// refuse. Format 10 also compresses new blocks. `Some(false)` never
    /// takes checksums away.
    pub log_checksums: Option<bool>,
    /// Encrypt the database (D-050-90). With `Some`, a new database is
    /// encrypted from its first byte and an encrypted one is opened with
    /// this key; a wrong key is an error that changes nothing. `None` (the
    /// default) creates a plain database and cannot open an encrypted one.
    /// Giving a key for an existing plain database is an error, because it
    /// is not encrypted in place: [`crate::copy::copy_database`] makes an
    /// encrypted copy of it. Encryption brings its own checks and always
    /// compresses, so `block_compression` and `log_checksums` say nothing
    /// here.
    pub encryption: Option<crate::encryption::Encryption>,
    /// Keep the index rows of sealed blocks on disk, in a file beside each
    /// block, and read them when a query needs them (D-050-88). Opening then
    /// reads no claim of a sealed block, and memory grows with what is
    /// written after the open and not with the database. It costs disk, and
    /// a first read of an id costs a page or two. `false` (the default)
    /// builds every index in memory at each open.
    ///
    /// The files are made from the blocks. An open that finds one missing or
    /// of another block reads that shard's blocks and writes it, so this can
    /// be turned on and off at any open. Damage inside a block is then found
    /// when its page is read and not at the open. With no
    /// `block_cache_bytes`, `memory_budget` or shared runtime, the block
    /// cache is held to 256 MiB.
    pub saved_catalogue: bool,
    /// Threads and cache to share with other open databases (D-050-70).
    /// `None` (the default) starts threads for this one alone. With a
    /// runtime, `io_threads` is ignored, `index_partitions` says how the
    /// index is divided and not how many threads derive it, and the
    /// runtime's cache budget, if it has one, replaces `block_cache_bytes`
    /// and the cache's share of `memory_budget`. Not stored.
    pub runtime: Option<crate::runtime::EngineRuntime>,
}

/// Whether tests run on encrypted databases. One that is about the bytes of
/// a plain database, or an older format, has nothing to check then.
#[cfg(feature = "fault-injection")]
#[doc(hidden)]
pub fn testing_encrypted() -> bool {
    std::env::var_os("INFINITE_DB_TEST_ENCRYPTION").is_some()
}

/// The closed database at `root` with the key the tests run under, if any.
#[cfg(feature = "fault-injection")]
#[doc(hidden)]
pub fn testing_root(root: &Path) -> DbRoot {
    encryption::unlock_root(root, default_encryption().as_ref()).unwrap()
}

/// None. With the test hooks, `INFINITE_DB_TEST_ENCRYPTION=1` in the
/// environment runs every test that does not choose for itself on encrypted
/// databases.
fn default_encryption() -> Option<crate::encryption::Encryption> {
    #[cfg(feature = "fault-injection")]
    if testing_encrypted() {
        let master = crate::encryption::MasterKey::from_bytes([0x5A; 32]);
        return Some(crate::encryption::Encryption::new(Arc::new(master)));
    }
    None
}

/// Off. With the test hooks, `INFINITE_DB_TEST_CATALOGUE=1` in the
/// environment turns it on for every test that does not choose for itself.
fn default_catalogue() -> bool {
    cfg!(feature = "fault-injection") && std::env::var_os("INFINITE_DB_TEST_CATALOGUE").is_some()
}

impl Default for OpenOptions {
    fn default() -> Self {
        Self {
            shard_count: 8,
            replication: ReplicationGatePolicy::NotApplicable,
            io: IoThreadConfig::default(),
            fast_path: TimedFastPathPolicy::default(),
            checkpoint_commits: 64,
            checkpoint_overhead: Some(0.05),
            capacity_bytes: None,
            reverse_index: crate::options::ReverseIndex::All,
            block_cache_bytes: None,
            memory_budget: None,
            index_memory_bytes: None,
            system_kind_names: None,
            block_compression: None,
            log_checksums: None,
            encryption: default_encryption(),
            saved_catalogue: default_catalogue(),
            index_partitions: 0,
            durability_window: None,
            io_threads: 0,
            runtime: None,
        }
    }
}

pub(crate) struct Recovered {
    pub root: DbRoot,
    /// Which shard holds which ids; `tails[i]` belongs to its `leaves()[i]`.
    pub router: Router,
    pub tails: Vec<Vec<Claim>>,
    /// Each shard's blocks, in the same order as `tails`. Open reads block
    /// files here and nowhere else (D-050-87).
    pub blocks: Vec<ShardBlocks>,
    pub watermarks: std::sync::Arc<SessionWatermarks>,
    pub store: std::sync::Arc<SessionWalStore>,
    pub options: OpenOptions,
    pub next_snapshot: u64,
    pub next_commit_seq: u64,
    /// Blocks that failed to read, left on disk (M6).
    pub quarantined_blocks: Vec<(crate::block::BlockId, String)>,
    /// This database's id, if it has needed one, the writers its imports
    /// brought, and the order of its claims, which follows from both.
    pub replica: Option<crate::replica::ReplicaId>,
    pub writers: crate::writer_map::WriterMap,
    pub order: crate::claim_order::ClaimOrder,
}

/// Threads open works on: what `io_threads` or the shared runtime allows
/// for shard I/O, and one per CPU when neither says.
pub(crate) fn threads(options: &OpenOptions) -> usize {
    match (&options.runtime, options.io_threads) {
        (Some(runtime), _) => runtime.io().io_threads().min(parallel::cpus()),
        (None, 0) => parallel::cpus(),
        (None, n) => n.min(parallel::cpus()),
    }
}

/// Check the key of the database at `root`, or make the keys of a new one.
/// This comes before every other read: recovery cuts a log at its first
/// unreadable record, and under a wrong key each one is (D-050-90).
fn unlock(root: &Path, options: &OpenOptions, found: Option<u32>) -> Result<DbRoot, StorageError> {
    let encrypted = format::is_encrypted(root)?;
    let Some(encryption) = &options.encryption else {
        return if encrypted {
            Err(StorageError::KeyRequired)
        } else {
            Ok(DbRoot::new(root, None))
        };
    };
    if !encrypted {
        if found.is_some() || encryption::has_data(root) {
            return Err(StorageError::NotEncrypted);
        }
        crate::fsio::create_dir_all(root)?;
        let keyed = encryption::create_vault(root, encryption)?;
        format::write_v11(&keyed)?;
        return Ok(keyed);
    }
    if found == Some(FORMAT_VERSION_V11) {
        return encryption::open_vault(root, encryption);
    }
    // Keys and no format: the creation stopped between the two, or the
    // marker was lost.
    let keyed = encryption::create_vault(root, encryption)?;
    format::write_v11(&keyed)?;
    Ok(keyed)
}

/// The format of the database at `root`, `None` for a new one. An error if
/// this build cannot open it, which must not write there either.
pub(crate) fn supported_format(root: &Path) -> Result<Option<u32>, StorageError> {
    match format::read_format(root)? {
        Some(found) if !(FORMAT_VERSION_V6..=FORMAT_VERSION_V11).contains(&found) => {
            Err(StorageError::UnsupportedFormat {
                found,
                supported: FORMAT_VERSION_V11,
            })
        }
        found => Ok(found),
    }
}

pub(crate) fn recover(
    root: &Path,
    options: OpenOptions,
    cache: &Arc<BlockCache>,
) -> Result<Recovered, EngineError> {
    let asked = (root, options.clone());
    let found = supported_format(root)?;
    let creating = found.is_none();
    let root = &unlock(root, &options, found)?;
    crate::fsio::create_dir_all(root.path())?;
    format::ensure_v6(root)?;
    if options.block_compression.unwrap_or(creating) {
        format::ensure_v9(root)?;
    }
    // Format 10 includes 9, so a caller that wants no compression gets no
    // checksums either unless it asks for them.
    let checked = creating && options.block_compression != Some(false);
    if options.log_checksums.unwrap_or(checked) {
        format::begin_checks(root)?;
    }
    let adding_checks = format::checks_pending(root);
    if adding_checks {
        format::check_state_files(root)?;
    }
    crate::checkpoint::discard_tmp(root);
    crate::commit_log::discard_tmp(root);
    let converted_v1 = crate::commit_log::convert_old_if_needed(root)?;
    let checkpoint = crate::checkpoint::load(root)?;
    let shard_count = options.shard_count.max(1);
    format::settle_shard_count(root, shard_count)?;
    let router = settle_router(root, shard_count)?;
    remove_unrouted_shards(root, &router)?;
    let shard_count = router.len();
    let mut options = options;
    options.shard_count = router.base();
    options.system_kind_names = Some(format::settle_system_kind_names(
        root,
        options.system_kind_names,
        creating,
    )?);
    if creating {
        // Every copy of this folder, however it is made, must know which
        // replica it is a copy of (D-050-95).
        crate::replica::load_or_mint_replica(root)?;
    }
    let window_cut = crate::durability::read_cut(root)?;
    let threads = threads(&options);
    let ids: Vec<u16> = router.leaves().iter().map(|leaf| leaf.shard).collect();
    // Before anything that asks which revision is newer (D-050-93).
    let replica = crate::replica::load_replica(root)?;
    let writers = crate::writer_map::WriterMap::load(root)?;
    let order = writers.order(replica);
    let catalogues = options.saved_catalogue.then_some(&order);
    let mut blocks = load_blocks(root, &ids, Some(cache), threads, catalogues)?;
    let mut next_blocks = Vec::with_capacity(shard_count);
    let mut quarantined_blocks = Vec::new();
    for (id, loaded) in ids.iter().zip(&mut blocks) {
        quarantined_blocks.append(&mut loaded.corrupt);
        // Matches `ShardState::open`: one past the newest block, else 1.
        next_blocks.push((*id, loaded.newest_local.unwrap_or(0).saturating_add(1)));
    }
    let wal_ids = list_session_wal_ids(root)?;
    // A commit that never returned can be whole in the system's cache and
    // not on the disk. What follows spreads it over the shards one by one, so
    // it has to be on the disk first (D-050-98).
    parallel::map(threads, wal_ids.clone(), |session| {
        // Windows syncs only what is open for writing.
        fs::File::options()
            .write(true)
            .open(wal_path(root, session))?
            .sync_all()
    })
    .into_iter()
    .collect::<std::io::Result<()>>()?;
    if let Some(first) = wal_ids.first() {
        crate::fsio::sync_parent(&wal_path(root, *first))?;
    }
    let load_tail = |(id, blocks): (u16, &ShardBlocks)| -> Result<Vec<Claim>, EngineError> {
        let path = shard_path(root, usize::from(id));
        // A seal after the checkpoint truncated the tail it measured (C2).
        let synced = checkpoint
            .as_ref()
            .and_then(|record| record.tail_floor(id, blocks.newest_local));
        if window_cut.is_some() {
            // A durability window wrote tails before their logs were
            // durable. Past the checkpoint, the cut logs are the truth:
            // drop the tail there and let replay rebuild it (D-050-52).
            // A log that already got its checksums was cut before that.
            let keep = synced.unwrap_or(shard_log::start_len(root));
            let cut = adding_checks && shard_log::is_checked(&path)?;
            if !cut && fs::metadata(&path).is_ok_and(|meta| meta.len() > keep) {
                shard_log::truncate(&path, keep)?;
            }
        }
        let loaded = shard_log::load(root, id, synced)?;
        let mut tail = loaded.claims;
        let file_len = fs::metadata(&path).map(|meta| meta.len()).unwrap_or(0);
        if loaded.end > synced.unwrap_or(shard_log::start_len(root)) {
            // The session logs that also hold these claims are about to go.
            shard_log::settle(&path, loaded.end)?;
        } else if loaded.end < file_len {
            shard_log::truncate(&path, loaded.end)?;
        }
        if matches!(loaded.format, Some(LogFormat::Plain)) && adding_checks {
            shard_log::rewrite(root, usize::from(id), &tail)?;
        }
        retain_new(blocks, &mut tail);
        Ok(tail)
    };
    let mut tails = parallel::map(
        threads,
        ids.iter().copied().zip(&blocks).collect(),
        load_tail,
    )
    .into_iter()
    .collect::<Result<Vec<_>, _>>()?;
    if adding_checks {
        format::finish_checks(root)?;
    }
    let store = SessionWalStore::open(root.clone(), options.replication);
    let watermarks = SessionWatermarks::open(root)?;
    if let Some(cut) = &window_cut {
        crate::durability::apply_cut(root, cut, &wal_ids)?;
    }
    // What the session logs give each shard, less what it has.
    let mut fresh = vec![Vec::new(); shard_count];
    let mut wal_commits = Vec::new();
    let mut recovered_sessions = Vec::new();

    for session in wal_ids {
        match SessionWalReader::open(root, session)
            .and_then(|reader| reader.read_recoverable_frames())
        {
            Err(err) => store.quarantine(session, err.to_string()),
            Ok(recovered) => {
                if let Some(torn) = &recovered.torn {
                    // Keep the log as found before recovery truncates it.
                    let wal = wal_path(root, session);
                    let kept = wal.with_extension("wal.torn");
                    fs::copy(&wal, &kept)?;
                    crate::fsio::sync_parent(&kept)?;
                    store.note_torn(session, format!("{} at byte {}", torn.reason, torn.offset));
                }
                let frames = recovered.frames;
                let (groups, trailing) = split_frames(frames);
                let mut stage = |claim: Claim| fresh[router.route(claim.id())].push(claim);
                for (group, checkpoint) in groups {
                    wal_commits.push(WalCommit {
                        session,
                        checkpoint,
                    });
                    group.into_iter().for_each(&mut stage);
                }
                if !trailing.is_empty() {
                    stage(interrupted_claim(
                        session,
                        &trailing,
                        options.system_kind_names.unwrap_or_default(),
                    ));
                }
                recovered_sessions.push(session);
            }
        }
    }
    for ((claims, tail), blocks) in fresh.iter_mut().zip(&mut tails).zip(&blocks) {
        if claims.is_empty() {
            continue;
        }
        let held: HashSet<Key> = tail.iter().map(Claim::residence_key).collect();
        claims.retain(|claim| !held.contains(&claim.residence_key()));
        retain_new(blocks, claims);
        tail.extend(claims.iter().cloned());
    }

    let mut unreadable = false;
    for (tail, blocks) in tails.iter().zip(&blocks) {
        if let Some(base) = &blocks.saved {
            unreadable |= base.drop_unreadable(root, tail)?;
        }
    }
    if unreadable {
        // No log was changed yet but for torn ends. Without a catalogue the
        // shard's blocks are read, and the damaged one is set aside.
        let (root, options) = asked;
        return recover(root, options, cache);
    }

    // Shards and `commits.bin` become durable before the WAL is truncated.
    // A crash between those steps still has the WAL as the recovery source.
    for (index, claims) in fresh.iter().enumerate() {
        if !claims.is_empty() {
            let mut log = ShardLog::open(root, usize::from(router.shard_id(index)))?;
            log.append(claims)?;
            log.sync()?;
        }
    }
    let commits_floor = if converted_v1 {
        None
    } else {
        checkpoint.as_ref().map(|record| record.commits_len)
    };
    let mut highest: BTreeMap<u32, RevisionId> = BTreeMap::new();
    for claim in tails.iter().flatten() {
        note_session(&mut highest, claim.session().0, claim.revision());
    }
    for (sid, revision) in blocks.iter().flat_map(ShardBlocks::newest_by_session) {
        note_session(&mut highest, sid, revision);
    }
    for revision in highest.values() {
        watermarks.stamp_floor().raise(revision.stamp());
    }
    let next_commit_seq = rebuild_commit_log(root, &wal_commits, commits_floor, &highest)?;
    for session in recovered_sessions {
        let mut writer = SessionWalWriter::open(root, session)?;
        // Recovery has no live pending batch; clearing it is correct.
        writer.truncate_to(HEADER_LEN)?;
    }

    // Session 0 keeps a watermark. Every other session found on disk is
    // finished, so it folds (D-050-45): no watermark, admitted in full.
    if let Some(&revision) = highest.get(&GLOBAL_SESSION) {
        watermarks
            .watermark_for(SessionId(GLOBAL_SESSION))
            .seed_allocated(revision);
    }
    let mut next = watermarks.counters().next_session.max(1);
    for &sid in highest.keys() {
        next = next.max(sid.saturating_add(1));
    }
    watermarks.raise_next_session(next)?;
    let folded_ceiling = highest
        .iter()
        .filter(|(sid, _)| **sid != GLOBAL_SESSION)
        .map(|(_, revision)| *revision)
        .max()
        .unwrap_or(RevisionId::ZERO);
    watermarks.fold_recovered(folded_ceiling);
    store.gc_finished_logs()?;

    let mut shards = Vec::with_capacity(shard_count);
    for leaf in router.leaves() {
        shards.push((
            leaf.shard,
            crate::checkpoint::current_shard_len(root, usize::from(leaf.shard)),
        ));
    }
    crate::checkpoint::write(
        root,
        &crate::checkpoint::CheckpointRecord {
            shards,
            blocks: next_blocks,
            commits_len: crate::checkpoint::current_commits_len(root),
        },
    )?;

    Ok(Recovered {
        root: root.clone(),
        router,
        tails,
        blocks,
        watermarks,
        store,
        options,
        next_snapshot: snapshot_store::next_snapshot_id(root)?,
        next_commit_seq,
        quarantined_blocks,
        replica,
        writers,
        order,
    })
}

struct WalCommit {
    session: SessionId,
    checkpoint: IntentCheckpoint,
}

fn rebuild_commit_log(
    root: &(impl Root + ?Sized),
    wal_commits: &[WalCommit],
    commits_floor: Option<u64>,
    highest: &BTreeMap<u32, RevisionId>,
) -> Result<u64, EngineError> {
    let mut records = commit_log::load_with_floor(root, commits_floor)?;
    let mut seen: HashSet<(u32, RevisionId, RevisionId)> = records
        .iter()
        .map(|record| (record.session.0, record.first, record.last))
        .collect();
    let mut missing: Vec<&WalCommit> = wal_commits
        .iter()
        .filter(|commit| {
            seen.insert((
                commit.session.0,
                commit.checkpoint.first_revision,
                commit.checkpoint.last_revision,
            ))
        })
        .collect();
    missing.sort_by_key(|commit| {
        (
            commit.checkpoint.commit_seq,
            commit.checkpoint.last_revision,
        )
    });
    let mut vector = records
        .last()
        .map(|record| record.vector.clone())
        .unwrap_or_default();
    let mut next_seq = records.len() as u64 + 1;
    // Sessions from before the commit log (0.5.0) have claims, and no record
    // that a vector could have them from. A commit found now came after
    // them, so its cut must admit them (D-050-67).
    let from_wal: HashSet<u32> = wal_commits.iter().map(|commit| commit.session.0).collect();
    let recorded: HashSet<u32> = records.iter().map(|record| record.session.0).collect();
    let unrecorded: Vec<(SessionId, RevisionId)> = highest
        .iter()
        .filter(|(sid, _)| !from_wal.contains(sid) && !recorded.contains(sid))
        .map(|(sid, revision)| (SessionId(*sid), *revision))
        .collect();
    for commit in missing {
        let last = commit.checkpoint.last_revision;
        for (session, revision) in &unrecorded {
            vector.raise(*session, last.min(*revision));
        }
        vector.insert(commit.session, last);
        records.push(CommitRecord {
            session: commit.session,
            first: commit.checkpoint.first_revision,
            last: commit.checkpoint.last_revision,
            vector: vector.clone(),
        });
        next_seq = next_seq.max(commit.checkpoint.commit_seq.saturating_add(1));
    }
    // Recovery rewrites `commits.bin` as v2 so a torn or zero-filled tail
    // and a leftover v1 file cannot survive open. The CommitLog worker
    // opens its handle after this rename.
    commit_log::rewrite(root, &records)?;
    for commit in wal_commits {
        next_seq = next_seq.max(commit.checkpoint.commit_seq.saturating_add(1));
    }
    Ok(next_seq.max(1))
}

fn note_session(highest: &mut BTreeMap<u32, RevisionId>, sid: u32, revision: RevisionId) {
    highest
        .entry(sid)
        .and_modify(|current| {
            if revision > *current {
                *current = revision;
            }
        })
        .or_insert(revision);
}

fn split_frames(frames: Vec<SessionWalFrame>) -> (Vec<(Vec<Claim>, IntentCheckpoint)>, Vec<Claim>) {
    let mut groups = Vec::new();
    let mut current = Vec::new();
    for frame in frames {
        match frame {
            SessionWalFrame::Claim(claim) => current.push(claim),
            SessionWalFrame::Intent(checkpoint) => {
                groups.push((std::mem::take(&mut current), checkpoint));
            }
        }
    }
    (groups, current)
}

/// The stored router, or the depth-0 router of `base` shards, written now.
/// A database from before D-050-48 converts here: `hash % base` is the top
/// level of the trie, so no claim moves.
/// Remove shard files the router does not name: a split's parent after
/// its commit, or a child left by a split that crashed before it
/// (D-050-48, D-050-53). Nothing reads them.
fn remove_unrouted_shards(root: &(impl Root + ?Sized), router: &Router) -> std::io::Result<()> {
    let dir = root.path().join("shards");
    let Ok(entries) = fs::read_dir(&dir) else {
        return Ok(());
    };
    let live: HashSet<u16> = router.leaves().iter().map(|leaf| leaf.shard).collect();
    for entry in entries {
        let entry = entry?;
        let name = entry.file_name();
        let text = name.to_string_lossy();
        let stem = text.strip_suffix(".log").unwrap_or(&text);
        let Ok(id) = stem.parse::<u16>() else {
            continue;
        };
        if !live.contains(&id) {
            crate::reshard::clear_shard_files(root, id)?;
        }
    }
    Ok(())
}

fn settle_router(root: &(impl Root + ?Sized), base: usize) -> Result<Router, EngineError> {
    if let Some(router) = routing::read(root)? {
        if router.base() != base {
            return Err(StorageError::ShardCountMismatch {
                stored: router.base(),
                requested: base,
            }
            .into());
        }
        return Ok(router);
    }
    let router = Router::modulo(base);
    routing::write(root, &router)?;
    Ok(router)
}

/// Keep the first copy of each of `claims` that no block holds.
fn retain_new(blocks: &ShardBlocks, claims: &mut Vec<Claim>) {
    let mut wanted: HashSet<Key> = claims.iter().map(Claim::residence_key).collect();
    for sealed in blocks.sealed_among(&wanted) {
        wanted.remove(&sealed);
    }
    claims.retain(|claim| wanted.remove(&claim.residence_key()));
}

fn interrupted_claim(
    session: SessionId,
    trailing: &[Claim],
    names: crate::kind::SystemKindNames,
) -> Claim {
    let first = trailing[0].revision();
    let last = trailing[trailing.len() - 1].revision();
    let record = OperationErrorRecord {
        kind: ErrorKind::InterruptedSessionIntent,
        revision_range: OperationRevisionRange::new(first, last),
        source_space: trailing[0].scope(),
        entries: trailing
            .iter()
            .enumerate()
            .map(|(index, _)| ErrorRecordEntry {
                index,
                item_id: 0,
                class: ErrorKind::InterruptedSessionIntent,
                message: format!("session {} durable without checkpoint", session.0),
            })
            .collect(),
    };
    Claim::new(
        NodeId::generate(),
        last,
        ERROR_SCOPE,
        names.kind_for(crate::kind::SystemKind::Error),
    )
    .with_payload(encode_error_record(&record))
}
