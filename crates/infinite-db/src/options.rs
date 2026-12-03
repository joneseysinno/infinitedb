//! How a database is opened.
//!
//! [`OpenOptions`] is the recovery and layout knob from the write path.
//! [`crate::InfiniteDb`] is the call surface over sessions, claims, frames, and
//! the feed. The two stay separate: opening a directory is not a query.

pub use crate::open::OpenOptions;
