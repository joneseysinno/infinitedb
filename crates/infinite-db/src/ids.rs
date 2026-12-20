//! Intrinsic identifiers. A node id is random and is never derived from a place.

use std::fmt;
use std::str::FromStr;

use crate::hlc::HlcStamp;

/// Scope handle. Where a claim was filed. The only location a frame sees.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct SpaceId(pub u64);

/// Intrinsic identity. `u128`, random, never derived from position or contents.
#[derive(Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct NodeId(u128);

impl NodeId {
    pub const fn from_raw(raw: u128) -> Self {
        Self(raw)
    }

    pub const fn raw(self) -> u128 {
        self.0
    }

    /// Draw a fresh id from the operating system generator.
    pub fn generate() -> Self {
        let mut bytes = [0u8; 16];
        getrandom::fill(&mut bytes).expect("operating system random source");
        Self(u128::from_le_bytes(bytes))
    }
}

impl fmt::Display for NodeId {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{:032x}", self.0)
    }
}

impl fmt::Debug for NodeId {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "NodeId({self})")
    }
}

/// `NodeId` text is 32 hexadecimal digits, optional `0x` prefix.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct NodeIdParseError;

impl fmt::Display for NodeIdParseError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("node id must be 32 hexadecimal digits")
    }
}

impl std::error::Error for NodeIdParseError {}

impl FromStr for NodeId {
    type Err = NodeIdParseError;

    fn from_str(text: &str) -> Result<Self, Self::Err> {
        let hex = text.strip_prefix("0x").unwrap_or(text);
        if hex.len() != 32 || !hex.chars().all(|c| c.is_ascii_hexdigit()) {
            return Err(NodeIdParseError);
        }
        u128::from_str_radix(hex, 16)
            .map(Self)
            .map_err(|_| NodeIdParseError)
    }
}

/// Hybrid logical revision. `(id, revision)` is the supersession key.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct RevisionId(HlcStamp);

impl Default for RevisionId {
    fn default() -> Self {
        Self::ZERO
    }
}

impl RevisionId {
    pub const ZERO: Self = Self(HlcStamp::ZERO);
    /// Above every revision a clock can mint. A folded session's ceiling in
    /// a [`crate::session::VersionVector`]: every revision of it is admitted.
    pub const MAX: Self = Self(HlcStamp {
        physical_ms: 0x0000_FFFF_FFFF_FFFF,
        logical: u16::MAX,
        session: u32::MAX,
        sequence: u32::MAX,
    });

    pub const fn legacy(sequence: u64) -> Self {
        Self(HlcStamp::legacy(sequence))
    }

    pub const fn from_stamp(stamp: HlcStamp) -> Self {
        Self(stamp)
    }

    pub fn stamp(self) -> HlcStamp {
        self.0
    }

    pub fn legacy_sequence(self) -> u64 {
        self.0.legacy_sequence()
    }

    pub fn session(self) -> u32 {
        self.0.session
    }

    pub fn sequence(self) -> u32 {
        self.0.sequence
    }

    pub fn is_global_legacy(self) -> bool {
        self.0.is_legacy_embedded()
    }

    pub fn next_global(self) -> Self {
        debug_assert!(self.is_global_legacy());
        Self::legacy(self.legacy_sequence().saturating_add(1))
    }

    /// Predecessor in session-0 order. `ZERO` maps to itself.
    ///
    /// Non-legacy stamps step the sequence component only, matching 0.4.1.
    pub fn predecessor(self) -> Self {
        if self.is_global_legacy() {
            Self::legacy(self.legacy_sequence().saturating_sub(1))
        } else {
            let mut stamp = self.0;
            stamp.sequence = stamp.sequence.saturating_sub(1);
            Self(stamp)
        }
    }
}

impl PartialOrd for RevisionId {
    fn partial_cmp(&self, other: &Self) -> Option<std::cmp::Ordering> {
        Some(self.cmp(other))
    }
}

impl Ord for RevisionId {
    fn cmp(&self, other: &Self) -> std::cmp::Ordering {
        self.0.cmp(&other.0)
    }
}

impl fmt::Display for RevisionId {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let stamp = self.0;
        write!(
            f,
            "{}:{}:{}:{}",
            stamp.physical_ms, stamp.logical, stamp.session, stamp.sequence
        )
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::hlc::HlcStamp;
    use std::collections::HashSet;

    #[test]
    fn node_ids_do_not_collide_across_a_million_draws() {
        let mut seen = HashSet::with_capacity(1_000_000);
        for _ in 0..1_000_000 {
            assert!(seen.insert(NodeId::generate()));
        }
    }

    #[test]
    fn node_id_display_roundtrip() {
        let id = NodeId::from_raw(0x0123_4567_89ab_cdef_fedc_ba98_7654_3210);
        let text = id.to_string();
        assert_eq!(text.len(), 32);
        assert_eq!(text.parse::<NodeId>().unwrap(), id);
        assert_eq!(format!("0x{text}").parse::<NodeId>().unwrap(), id);
    }

    #[test]
    fn legacy_orders_before_hlc_era_stamps() {
        let legacy = RevisionId::legacy(100);
        let hlc = RevisionId::from_stamp(HlcStamp {
            physical_ms: 1,
            logical: 0,
            session: 1,
            sequence: 0,
        });
        assert!(legacy < hlc);
    }

    #[test]
    fn global_allocator_monotone_in_session_zero() {
        let a = RevisionId::legacy(1);
        let b = a.next_global();
        let c = b.next_global();
        assert!(a < b && b < c);
        assert_eq!(b.legacy_sequence(), 2);
        assert_eq!(c.legacy_sequence(), 3);
        assert_eq!(a.session(), crate::hlc::GLOBAL_SESSION);
    }
}
