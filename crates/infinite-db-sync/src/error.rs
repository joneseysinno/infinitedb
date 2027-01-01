use std::fmt;
use std::io;

use infinite_db::EngineError;

use crate::protocol::{Code, ErrorBody};
use crate::wire::WireError;

/// Why a sync did not finish. What was done before it stays done, and the
/// next sync goes on from there.
#[derive(Debug)]
#[non_exhaustive]
pub enum SyncError {
    /// The server was not reached, or its answer was lost. Try again later.
    Offline(io::Error),
    /// The server said no.
    Server(ErrorBody),
    /// This database is a copy of one that has synced since, or one that was
    /// put back from an old backup. It may not send: it would sign new edits
    /// with names already used. Make a new database, sync it, and enter there
    /// what [`crate::Link::unsent`] lists.
    Copied,
    /// One save is larger than the server takes in one request.
    SaveTooLarge {
        bytes: u64,
        limit: u64,
    },
    /// What the server answered is not what it should be.
    Protocol(String),
    /// Claims from before infinite-db 0.5.1 have no commit record, so it is
    /// not known which belong together. `Database::record_past_commits` tells.
    Unrecorded {
        claims: usize,
    },
    /// A file beside the database, or the login, cannot be used.
    Local(String),
    Io(io::Error),
    Engine(EngineError),
}

impl SyncError {
    pub fn code(&self) -> Option<Code> {
        match self {
            SyncError::Server(body) => Some(body.code),
            _ => None,
        }
    }
}

impl fmt::Display for SyncError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            SyncError::Offline(err) => write!(f, "the server was not reached: {err}"),
            SyncError::Server(body) => write!(f, "the server refused: {}", body.message),
            SyncError::Copied => f.write_str(
                "this database is an old copy of one that has synced since, so it may not send",
            ),
            SyncError::SaveTooLarge { bytes, limit } => write!(
                f,
                "one save is {bytes} bytes and the server takes {limit} at a time"
            ),
            SyncError::Protocol(what) => write!(f, "unexpected answer: {what}"),
            SyncError::Unrecorded { claims } => write!(
                f,
                "{claims} claims have no commit record; run record_past_commits first"
            ),
            SyncError::Local(what) => f.write_str(what),
            SyncError::Io(err) => write!(f, "{err}"),
            SyncError::Engine(err) => write!(f, "{err}"),
        }
    }
}

impl std::error::Error for SyncError {}

impl From<io::Error> for SyncError {
    fn from(err: io::Error) -> Self {
        SyncError::Io(err)
    }
}

impl From<EngineError> for SyncError {
    fn from(err: EngineError) -> Self {
        SyncError::Engine(err)
    }
}

impl From<WireError> for SyncError {
    fn from(err: WireError) -> Self {
        SyncError::Protocol(err.to_string())
    }
}
