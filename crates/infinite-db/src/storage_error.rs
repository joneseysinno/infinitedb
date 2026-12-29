//! Failures of the on-disk residence layer.
//!
//! Opening a V4 or V5 directory is refused here. The engine does not translate
//! that into a read of the old files.

use std::io;

#[derive(Debug)]
#[non_exhaustive]
pub enum StorageError {
    UnsupportedFormat {
        found: u32,
        supported: u32,
    },
    /// `OpenOptions::shard_count` differs from the count the database was
    /// created with (D-050-29). Ids route by `hash % shard_count`, so a
    /// different count would hide claims and split one id's history.
    /// `stored` is the recorded count; for a database from before 0.5.2
    /// with no record, it is the lowest count its shard files allow.
    ShardCountMismatch {
        stored: usize,
        requested: usize,
    },
    /// `OpenOptions::system_kind_names` differs from the spelling rule the
    /// database was created with (D-050-61). Changing it would change what
    /// stored claims mean.
    SystemKindNamesMismatch {
        stored: crate::kind::SystemKindNames,
        requested: crate::kind::SystemKindNames,
    },
    /// The database is encrypted and `OpenOptions::encryption` is `None`
    /// (D-050-90).
    KeyRequired,
    /// The key given is not this database's. Nothing was changed.
    WrongKey,
    /// The key provider could not reach its key. Nothing was changed.
    KeyUnavailable(String),
    /// `meta/keys.bin` and its copy `meta/keys.bak` are missing, damaged or
    /// changed. Nothing was changed; put one back from a backup.
    KeysDamaged(String),
    /// Encryption was asked for and the database has none. An existing
    /// database is copied into a new encrypted one, not changed in place.
    NotEncrypted,
    /// Another process, or another handle in this one, has the database at
    /// this path open (D-050-94). Nothing was changed.
    InUse(std::path::PathBuf),
    Corrupt(String),
    Io(io::Error),
}

impl std::fmt::Display for StorageError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            StorageError::UnsupportedFormat { found, supported } => write!(
                f,
                "unsupported format {found}; this core opens format {supported}"
            ),
            StorageError::ShardCountMismatch { stored, requested } => write!(
                f,
                "database has {stored} shards but was opened with shard_count {requested}; \
                 open it with shard_count {stored}, or export and merge into a new database to reshard"
            ),
            StorageError::SystemKindNamesMismatch { stored, requested } => write!(
                f,
                "database reads system kinds as {stored:?} but was opened with {requested:?}; \
                 the rule is fixed when the database is created"
            ),
            StorageError::KeyRequired => {
                f.write_str("the database is encrypted; open it with OpenOptions::encryption")
            }
            StorageError::WrongKey => f.write_str("the key does not open this database"),
            StorageError::KeyUnavailable(why) => {
                write!(f, "the database's key is unavailable: {why}")
            }
            StorageError::KeysDamaged(why) => {
                write!(f, "the database's key files are unusable: {why}")
            }
            StorageError::NotEncrypted => f.write_str(
                "the database is not encrypted, and an existing one is not encrypted in place; \
                 make an encrypted copy with copy_database",
            ),
            StorageError::InUse(path) => write!(
                f,
                "the database at {} is already open, here or in another process; close it first",
                path.display()
            ),
            StorageError::Corrupt(message) => f.write_str(message),
            StorageError::Io(err) => write!(f, "{err}"),
        }
    }
}

impl std::error::Error for StorageError {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            StorageError::Io(err) => Some(err),
            _ => None,
        }
    }
}

impl From<io::Error> for StorageError {
    fn from(err: io::Error) -> Self {
        Self::Io(err)
    }
}
