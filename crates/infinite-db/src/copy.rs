//! Copying a database into a new one: to encrypt it, to change every key it
//! has, or to take its encryption away (D-050-92).
//!
//! A database is not encrypted in place. The disk may keep the plain bytes it
//! wrote over, and a stop halfway would leave some of each. A copy leaves the
//! old database whole until its owner is content with the new one.
//!
//! The copy goes file by file, through the readers and writers the database
//! itself uses, and reads each file back. At the end it opens both and
//! compares what they hold.

use std::io;
use std::path::{Path, PathBuf};
use std::sync::Arc;

use crate::encryption::{self, Encryption};
use crate::engine_error::EngineError;
use crate::folder_lock::{self, FolderLock};
use crate::sealed::{self, DbRoot, Root};
use crate::storage_error::StorageError;
use crate::write::Database;
use crate::writer_map::WriterMap;
use crate::{
    OpenOptions, backup, block_codec, branch_overlay, checkpoint, commit_log, format, shard_log,
};

/// What [`copy_database`] copied.
#[derive(Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub struct CopyReport {
    /// Revisions of claims on main, deletions included.
    pub revisions: usize,
    pub commits: usize,
    /// Branches, main included.
    pub branches: usize,
    /// Files of the old database that the new one goes without, and why:
    /// copies of damaged logs, and the end of a branch log that cannot be
    /// read. The old database still has them.
    pub left_out: Vec<(PathBuf, String)>,
}

/// Copy the database at `from` into a new one at `to`, which must not exist
/// or be empty.
///
/// `from_encryption` opens the old one, `None` if it is plain.
/// `to_encryption` encrypts the new one, under a new data key; with `None` it
/// is plain and new blocks and logs have checksums (format 10).
///
/// Nothing else may have the old database open; [`Database::backup`] copies
/// one that is. It is opened and closed once,
/// which finishes what a crash left, and is otherwise not changed. A database
/// with a block or a session log that cannot be read is refused.
///
/// The new database appears at `to` once it is complete; until then it is
/// `to` with `.partial` at the end. It is the same replica as the old one, so
/// write to only one of them from then on. The old one, and every backup of
/// it, stays as readable as it was: delete them once you trust the copy, and
/// note that a disk may keep deleted bytes for a while.
pub fn copy_database(
    from: impl AsRef<Path>,
    from_encryption: Option<&Encryption>,
    to: impl AsRef<Path>,
    to_encryption: Option<&Encryption>,
) -> Result<CopyReport, EngineError> {
    let (from, to) = (from.as_ref(), to.as_ref());
    if format::read_format(from)?.is_none() {
        return Err(refused(format!("{} is not a database", from.display())));
    }
    if to.exists() && std::fs::read_dir(to)?.next().is_some() {
        return Err(refused(format!("{} is not empty", to.display())));
    }
    let partial = partial_path(to)?;
    if partial.exists() {
        return Err(refused(format!(
            "{} is left from a copy that was stopped; delete it first",
            partial.display()
        )));
    }
    // Held to the end, so that nobody writes to the old one meanwhile.
    let lock = Arc::new(FolderLock::take(from)?);
    let old = encryption::unlock_root(from, from_encryption)?;
    let before = contents(&old, from_encryption, lock)?;
    crate::fsio::create_dir_all(&partial)?;
    let copied = (|| {
        if partial.canonicalize()?.starts_with(from.canonicalize()?) {
            return Err(refused("a database cannot be copied into itself".into()));
        }
        let new = match to_encryption {
            Some(encryption) => {
                let new = encryption::create_vault(&partial, encryption)?;
                format::write_v11(&new)?;
                new
            }
            None => {
                format::write_v10(&partial)?;
                DbRoot::new(&partial, None)
            }
        };
        let left_out = copy_files(&old, &new)?;
        let own = Arc::new(FolderLock::take(&partial)?);
        if contents(&new, to_encryption, own)? != before {
            return Err(refused(
                "the copy does not hold what the database holds".into(),
            ));
        }
        if to.exists() {
            // Empty, as checked above; this fails if it no longer is.
            std::fs::remove_dir(to)?;
        }
        std::fs::rename(&partial, to)?;
        crate::fsio::sync_parent(to)?;
        Ok(left_out)
    })();
    match copied {
        Ok(left_out) => Ok(CopyReport {
            revisions: before.revisions,
            commits: before.commits,
            branches: before.branches.len(),
            left_out,
        }),
        Err(err) => {
            let _ = std::fs::remove_dir_all(&partial);
            Err(err)
        }
    }
}

pub(crate) fn refused(why: String) -> EngineError {
    StorageError::Corrupt(why).into()
}

pub(crate) fn partial_path(to: &Path) -> Result<PathBuf, EngineError> {
    let mut name = to
        .file_name()
        .ok_or_else(|| refused(format!("{} is not a name for a database", to.display())))?
        .to_owned();
    name.push(".partial");
    Ok(to.with_file_name(name))
}

/// What a database and its copy must have in common.
#[derive(Debug, PartialEq, Eq)]
struct Contents {
    revisions: usize,
    /// Over the id, session and revision of every claim.
    keys: blake3::Hash,
    commits: usize,
    /// Over the session and revisions of every commit, in order.
    spans: blake3::Hash,
    /// Each branch, and the revisions written on it.
    branches: Vec<(crate::branch::Branch, Vec<crate::Claim>)>,
}

/// Open the database, take its [`Contents`] and close it, with its logs
/// checkpointed.
fn contents(
    root: &DbRoot,
    encryption: Option<&Encryption>,
    lock: Arc<FolderLock>,
) -> Result<Contents, EngineError> {
    let mut options = OpenOptions {
        encryption: encryption.cloned(),
        // Only the revisions are looked at, not the claims.
        block_cache_bytes: Some(1),
        // So that every block is read, and damage in one is found.
        saved_catalogue: false,
        ..OpenOptions::default()
    };
    if let Some(count) = format::read_shard_count(root)? {
        options.shard_count = count;
    }
    let db = Database::open_locked(root.path(), options, lock)?;
    if let Some((id, why)) = db.quarantined_blocks().first() {
        return Err(refused(format!(
            "block {} of shard {} cannot be read: {why}",
            id.local, id.shard
        )));
    }
    if let Some((session, why)) = db.quarantined_session_wals().first_key_value() {
        return Err(refused(format!(
            "the log of session {session} cannot be read: {why}"
        )));
    }
    let mut keys = db.revision_keys();
    keys.sort_unstable_by_key(|key| (key.id, key.revision, key.session));
    let mut hasher = blake3::Hasher::new();
    for key in &keys {
        hasher.update(&key.id.raw().to_le_bytes());
        hasher.update(&key.revision.stamp().pack().to_le_bytes());
        hasher.update(&key.session.0.to_le_bytes());
    }
    let spans = db.commit_spans()?;
    let mut span_hasher = blake3::Hasher::new();
    for (session, first, last) in &spans {
        span_hasher.update(&session.0.to_le_bytes());
        span_hasher.update(&first.stamp().pack().to_le_bytes());
        span_hasher.update(&last.stamp().pack().to_le_bytes());
    }
    let mut branches = Vec::new();
    for branch in db.branches() {
        let written = db.branch_claims(branch.id);
        branches.push((branch, written));
    }
    db.checkpoint()?;
    Ok(Contents {
        revisions: keys.len(),
        keys: hasher.finalize(),
        commits: spans.len(),
        spans: span_hasher.finalize(),
        branches,
    })
}

/// Every file under `dir`, named from `root`.
pub(crate) fn files_under(
    root: &Path,
    dir: &Path,
    out: &mut Vec<(String, PathBuf)>,
) -> io::Result<()> {
    for entry in std::fs::read_dir(dir)? {
        let entry = entry?;
        let path = entry.path();
        if entry.file_type()?.is_dir() {
            files_under(root, &path, out)?;
        } else {
            out.push((sealed::name_of(root, &path)?, path));
        }
    }
    Ok(())
}

type LeftOut = Option<(PathBuf, String)>;

/// Copy every file of the closed database `old`. Returns what was left out.
fn copy_files(old: &DbRoot, new: &DbRoot) -> Result<Vec<(PathBuf, String)>, EngineError> {
    let mut files = Vec::new();
    files_under(old.path(), old.path(), &mut files)?;
    files.sort();
    let threads = std::thread::available_parallelism().map_or(1, usize::from);
    let done = crate::parallel::map(threads, files, |(name, path)| {
        copy_file(old, new, &name, &path)
            .map_err(|err| refused(format!("{} was not copied: {err}", path.display())))
    });
    let mut left_out = Vec::new();
    for one in done {
        left_out.extend(one?);
    }
    // Lengths differ between a plain log and an encrypted one, so the new
    // checkpoint measures the new logs.
    if let Some(mut record) = checkpoint::load(old)? {
        for (shard, len) in &mut record.shards {
            *len = checkpoint::current_shard_len(new, usize::from(*shard));
        }
        record.commits_len = checkpoint::current_commits_len(new);
        checkpoint::write(new, &record)?;
    }
    Ok(left_out)
}

/// Copy the file `name` of `old`, read the copy back and compare. A file this
/// does not know is an error, so that nothing is lost in silence.
fn copy_file(old: &DbRoot, new: &DbRoot, name: &str, path: &Path) -> Result<LeftOut, EngineError> {
    let left_out = |why: &str| Ok(Some((path.to_path_buf(), why.to_owned())));
    let parts: Vec<&str> = name.split('/').collect();
    let file = *parts.last().expect("a file has a name");
    if file.contains(".damaged") || file.ends_with(".torn") {
        return left_out("a copy of a damaged log");
    }
    if file.ends_with(".tmp") {
        // An interrupted write; the file it was to replace is copied.
        return Ok(None);
    }
    match parts.as_slice() {
        // The new database has its own, and the checkpoint follows the logs.
        [
            "meta",
            "format_version.bin" | "keys.bin" | "keys.bak" | "checkpoint.bin",
        ] => {}
        // Each folder has a lock of its own, and a manifest is about the
        // backup it was written for.
        [folder_lock::NAME | backup::MANIFEST] => {}
        // Made again at each open.
        ["index_runs", ..] => {}
        [
            "meta",
            "shard_count.bin" | "routing.bin" | "reconstructed_commits.bin" | "index_plan.bin",
        ]
        | ["indexes", "layout.bin"] => {
            let bytes = sealed::read_whole(old, path)?;
            let copy = new.path().join(name);
            sealed::write_whole(new, &copy, &bytes)?;
            same(sealed::read_whole(new, &copy)? == bytes)?;
        }
        ["counters.bin"]
        | ["branches", "registry.bin"]
        | ["meta", "system_kinds.bin" | "replica_id.bin"]
        | ["snapshots", _] => {
            let bytes = format::read_state(old, path)?;
            let copy = new.path().join(name);
            format::write_state(new, &copy, &bytes)?;
            same(format::read_state(new, &copy)? == bytes)?;
        }
        ["meta", "writers.bin"] => same(WriterMap::copy(old, new)?)?,
        ["meta", "commits.bin"] => same(commit_log::copy(old, new)?)?,
        ["shards", log] if log.ends_with(".log") => {
            let shard: u16 = number(log, ".log")?;
            let len = std::fs::metadata(path)?.len();
            // The database was closed cleanly, so every byte is a record's.
            let claims = shard_log::load(old, shard, Some(len))?.claims;
            let len = shard_log::rewrite(new, usize::from(shard), &claims)?;
            same(shard_log::load(new, shard, Some(len))?.claims == claims)?;
        }
        ["shards", _, "blocks", block] if block.ends_with(".blk") => {
            same(block_codec::copy_block(old, new, path)?)?;
        }
        ["branches", log] if log.ends_with(".ovl") => {
            let id = crate::branch::BranchId(number(log, ".ovl")?);
            if let Some(why) = branch_overlay::copy_log(old, new, id)? {
                return left_out(&why);
            }
        }
        ["sessions", log] if log.ends_with(".wal") => {
            let session = crate::hlc::SessionId(number(log, ".wal")?);
            if crate::session_wal::has_frames(old, session) {
                return Err(refused(
                    "it still holds commits after the database was closed".into(),
                ));
            }
        }
        // Made again from the blocks by an open that wants them (D-050-88).
        ["shards", _, "blocks", catalogue]
            if catalogue.ends_with(".cat") || catalogue.ends_with(".cat.tmp") => {}
        // About a session log, and those are all empty by now.
        ["sessions", marker] if marker.ends_with(".retire") => {}
        _ => return Err(refused("it is not a file this build knows".into())),
    }
    Ok(None)
}

fn same(same: bool) -> Result<(), EngineError> {
    if same {
        Ok(())
    } else {
        Err(refused("the copy reads back differently".into()))
    }
}

/// The number that `file` is named after.
pub(crate) fn number<T: std::str::FromStr>(file: &str, suffix: &str) -> Result<T, EngineError> {
    file.strip_suffix(suffix)
        .and_then(|stem| stem.parse().ok())
        .ok_or_else(|| refused("its name holds no number".into()))
}
