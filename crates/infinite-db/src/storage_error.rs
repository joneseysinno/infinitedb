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
