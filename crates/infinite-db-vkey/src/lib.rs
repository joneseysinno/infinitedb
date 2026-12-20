//! Axis-agnostic vector keys.
//!
//! A key is one lane per axis: a bit-string prefix, its length in bits, and a
//! closed/open flag. This crate does not depend on the database.

#![cfg_attr(not(feature = "std"), no_std)]

extern crate alloc;

pub mod axis;
pub mod codec;
pub mod dispatch;
pub mod key;
pub mod measured;
pub mod order;
pub mod scalar;
pub mod soa;
pub mod structural;
pub mod trie;

#[cfg(target_arch = "x86_64")]
#[path = "simd/x86.rs"]
pub mod simd_x86;

#[cfg(target_arch = "aarch64")]
#[path = "simd/neon.rs"]
pub mod simd_neon;

/// Crate version. Versioned with `infinite-db`, usable on its own.
pub const VERSION: &str = env!("CARGO_PKG_VERSION");

pub use dispatch::batch_contains;
pub use key::{Lane, LaneTooLong, VectorKey};
pub use scalar::{BoxQuery, LaneSpan, contains, intersects_box};
