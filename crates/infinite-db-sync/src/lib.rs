//! Keeps a database in step with its copy on an `infinite-db-server`.
//!
//! The program that embeds infinite-db decides everything that is a choice:
//! which databases exist, which of them this computer keeps, when to sync,
//! and what to do when two people changed the same thing. This crate carries
//! it out. It never picks a winner: both edits are kept, and the newer one is
//! the latest until the program says otherwise.
//!
//! ```no_run
//! use infinite_db::InfiniteDb;
//! use infinite_db_sync::{Connector, Remote};
//! use std::sync::Arc;
//!
//! # fn main() -> Result<(), infinite_db_sync::SyncError> {
//! // Once per computer: trade the code an administrator made for a login.
//! let login = Remote::enrol("https://sync.example.com", "the-code")?;
//! // Keep `login` somewhere safe. It is this computer's password.
//!
//! let mut connector = Connector::new(Remote::connect("https://sync.example.com", &login)?);
//! let db = Arc::new(InfiniteDb::open("/data/project-1042")?);
//! connector.keep("project-1042", db, "/data/project-1042.sync")?;
//! for (name, outcome) in connector.sync_all() {
//!     println!("{name}: {outcome:?}");
//! }
//! # Ok(())
//! # }
//! ```

mod connector;
mod error;
pub mod files;
pub mod journal;
mod link;
pub mod meaning;
pub mod protocol;
mod transport;
pub mod wire;

pub use connector::{Connector, Remote};
pub use error::SyncError;
pub use link::{Choice, Link, Refused, SharedJournal, SyncReport};
pub use transport::{Http, Method, Request, Response, Transport};
