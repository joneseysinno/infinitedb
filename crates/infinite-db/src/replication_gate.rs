//! Session WAL replication gate (hardening D-P8).
//!
//! Embedded 0.5.0 has no replication target (D-050-3), so the default policy
//! certifies the replication gate by itself. A required gate still has to be
//! marked before a WAL may be deleted.

#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum ReplicationGatePolicy {
    /// A replication target is configured. The gate is marked explicitly.
    Required,
    /// Embedded database. The replication gate is certified with the other two.
    #[default]
    NotApplicable,
}
