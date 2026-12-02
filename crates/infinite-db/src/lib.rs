//! InfiniteDB 0.5 core.
//!
//! A durable, parallel ledger of claims plus their physical residence.
//! Structures built from claims are lenses and are not stored here.
//! Decisions: `SEMANTICS.md`. The storage shape is `STORAGE_CONTRACT.md`.

/// Crate version under construction. Milestones are `0.5.0-alpha.N`.
pub const VERSION: &str = env!("CARGO_PKG_VERSION");

pub mod adapter;
pub mod catalog;
pub mod claim;
pub mod claim_codec;
pub mod computation;
pub mod hlc;
pub mod ids;
pub mod kind;
pub mod kind_catalog;
pub mod provenance;
pub mod revision_codec;
pub mod tags;
pub mod validate;

#[cfg(test)]
mod tests {
    #[test]
    fn crate_version_is_the_050_prerelease() {
        assert!(crate::VERSION.starts_with("0.5.0-alpha"));
    }
}
