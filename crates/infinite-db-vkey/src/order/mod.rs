//! Serialization orders. A curve here is a block write order, not an identity.

use crate::codec;
use crate::key::VectorKey;

pub mod hilbert;
pub mod morton;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Order {
    /// Depth-first, children in lane-bit order. For a flat set of cells this is
    /// lexicographic on the encoded key.
    TrieDfs,
    Morton,
    Hilbert,
    /// Reverse lexicographic. A legal order that is deliberately not spatial.
    Pessimal,
}

pub fn sort_cells(keys: &mut [VectorKey], order: Order) {
    match order {
        Order::TrieDfs => keys.sort_by_key(codec::encode),
        Order::Morton => keys.sort_by_key(morton::rank),
        Order::Hilbert => keys.sort_by_key(hilbert::rank),
        Order::Pessimal => keys.sort_by_key(|key| core::cmp::Reverse(codec::encode(key))),
    }
}
