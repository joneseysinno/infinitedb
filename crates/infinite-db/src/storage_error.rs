//! Failures of the on-disk residence layer.
//!
//! Opening a V4 or V5 directory is refused here. The engine does not translate
//! that into a read of the old files.

use std::io;

#[derive(Debug)]
pub enum StorageError {
    UnsupportedFormat { found: u32, supported: u32 },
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
