//! Flow vectors grounded on chart positions (D-R14).
//!
//! Direction is the per-lane difference of the tail and head keys in the
//! lowest common chart-bearing container. `quantize_direction` matches
//! `infinite_db::reader_sdk` bit for bit. The id-subtraction example in the
//! core is a shape demo (INV-R-CORE-UNTOUCHED).

use std::collections::{BTreeMap, BTreeSet};

use infinite_db::ids::NodeId;
use infinite_db::kind::{Directionality, Polarity};
use infinite_db_vkey::key::Lane;

use crate::ReaderError;
use crate::cap::Containment;
use crate::claim_graph::ClaimGraph;
use crate::family::chart::ChartView;
use crate::family::place::PlaceForest;
use crate::mono::Sealed;

/// Default bucket width. Same constant as the core reader SDK.
pub const DEFAULT_BITS_PER_AXIS: u32 = 3;

/// One directed edge's displacement.
#[derive(Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub struct FlowVector {
    /// Edge id.
    pub edge: NodeId,
    /// Head minus tail, one component per lane. Saturated to `i64`.
    pub delta: Vec<i64>,
    /// [`quantize_direction`] of `delta`.
    pub quantized: Vec<u32>,
    /// Hops the tail was lifted to a direct child of the chart container.
    pub lift_tail: usize,
    /// Hops the head was lifted to a direct child of the chart container.
    pub lift_head: usize,
}

/// One axis of `quantize_direction`.
///
/// The bucket is the sign and `min(|delta|, 2^bits − 1)`, the same rule as
/// `reader_sdk::quantize_axis`. `delta` is `i64` so a lane wider than 31 bits
/// keeps its sign.
pub fn quantize_axis(delta: i64, bits_per_axis: u32) -> u32 {
    let max_level = (1u32 << bits_per_axis).saturating_sub(1);
    if delta == 0 {
        return 0;
    }
    let sign = if delta > 0 { 1u32 } else { 0u32 };
    let mag = u64::from(max_level).min(delta.unsigned_abs());
    1 + sign * (max_level + 1) + mag as u32
}

/// Bucket every lane.
pub fn quantize_direction(delta: &[i64], bits_per_axis: u32) -> Vec<u32> {
    delta
        .iter()
        .map(|component| quantize_axis(*component, bits_per_axis))
        .collect()
}

/// Directed edges that have positions in a common chart.
///
/// `links`, `forest`, and `chart` must share a cut. The vectors inherit it.
pub fn flow_vectors(
    links: &Sealed<ClaimGraph>,
    forest: &Sealed<PlaceForest>,
    chart: &Sealed<ChartView>,
) -> Result<Sealed<Vec<FlowVector>>, ReaderError> {
    if links.cut() != forest.cut() || links.cut() != chart.cut() {
        return Err(ReaderError::CutMismatch);
    }
    Ok(links.map_ref(|links| flow_vectors_at(links, forest.value(), chart.value())))
}

fn flow_vectors_at(links: &ClaimGraph, forest: &PlaceForest, chart: &ChartView) -> Vec<FlowVector> {
    let mut flows = Vec::new();
    for edge in links.edges() {
        if edge.claim.directionality() != Directionality::Directed || edge.claim.tombstone() {
            continue;
        }
        let Some(vector) = vector_of(edge.id, &edge.ends, forest, chart) else {
            continue;
        };
        flows.push(vector);
    }
    flows.sort_by_key(|flow| flow.edge);
    flows
}

/// Group edge ids by quantized direction.
pub fn group_by_direction(flows: &[FlowVector]) -> BTreeMap<Vec<u32>, Vec<NodeId>> {
    let mut groups: BTreeMap<Vec<u32>, Vec<NodeId>> = BTreeMap::new();
    for flow in flows {
        groups
            .entry(flow.quantized.clone())
            .or_default()
            .push(flow.edge);
    }
    for group in groups.values_mut() {
        group.sort();
    }
    groups
}

/// Inclusive box on the raw delta.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DirectionBox {
    /// Low corner, one value per lane.
    pub min: Vec<i64>,
    /// High corner, one value per lane.
    pub max: Vec<i64>,
}

/// Edges whose delta leaves the box.
pub fn outside_box<'a>(flows: &'a [FlowVector], region: &DirectionBox) -> Vec<&'a FlowVector> {
    flows.iter().filter(|flow| !inside(flow, region)).collect()
}

fn inside(flow: &FlowVector, region: &DirectionBox) -> bool {
    if flow.delta.len() != region.min.len() || flow.delta.len() != region.max.len() {
        return false;
    }
    flow.delta
        .iter()
        .zip(region.min.iter().zip(region.max.iter()))
        .all(|(value, (low, high))| value >= low && value <= high)
}

fn vector_of(
    edge: NodeId,
    ends: &[crate::claim_graph::End],
    forest: &PlaceForest,
    chart: &ChartView,
) -> Option<FlowVector> {
    let tails: Vec<NodeId> = ends
        .iter()
        .filter(|end| end.polarity == Polarity::Tail)
        .map(|end| end.node)
        .collect();
    let heads: Vec<NodeId> = ends
        .iter()
        .filter(|end| end.polarity == Polarity::Head)
        .map(|end| end.node)
        .collect();
    let tail = *tails.first()?;
    let head = *heads.first()?;
    let container = common_chart(forest, chart, tail, head)?;
    let (tail_at, tail_hops) = lift_under(forest, tail, container);
    let (head_at, head_hops) = lift_under(forest, head, container);
    let tail_key = chart.key_in(tail_at, container)?;
    let head_key = chart.key_in(head_at, container)?;
    if tail_key.lane_count() != head_key.lane_count() {
        return None;
    }
    let delta: Vec<i64> = tail_key
        .lanes
        .iter()
        .zip(head_key.lanes.iter())
        .map(|(from, to)| lane_delta(from, to))
        .collect();
    let quantized = quantize_direction(&delta, DEFAULT_BITS_PER_AXIS);
    Some(FlowVector {
        edge,
        delta,
        quantized,
        lift_tail: tail_hops,
        lift_head: head_hops,
    })
}

/// The ancestor of `node` that is a direct child of `container`, and the hop count.
fn lift_under(forest: &PlaceForest, node: NodeId, container: NodeId) -> (NodeId, usize) {
    let crate::mono::Resolved::Known(chain) = forest.ancestors_of(node) else {
        return (node, 0);
    };
    if chain.first().copied() == Some(container) {
        return (node, 0);
    }
    for (index, ancestor) in chain.iter().enumerate() {
        if chain.get(index + 1).copied() == Some(container) {
            return (*ancestor, index + 1);
        }
    }
    (node, 0)
}

fn common_chart(
    forest: &PlaceForest,
    chart: &ChartView,
    tail: NodeId,
    head: NodeId,
) -> Option<NodeId> {
    let crate::mono::Resolved::Known(Some(home)) = forest.lowest_common(&[tail, head]) else {
        return None;
    };
    let mut cursor = Some(home);
    let mut best: Option<(usize, NodeId)> = None;
    let mut guard = 0;
    while let Some(node) = cursor {
        let (tail_at, _) = lift_under(forest, tail, node);
        let (head_at, _) = lift_under(forest, head, node);
        if chart.has_chart(node)
            && chart.key_in(tail_at, node).is_some()
            && chart.key_in(head_at, node).is_some()
        {
            let depth = match forest.depth_of(node) {
                crate::mono::Resolved::Known(depth) => depth,
                _ => 0,
            };
            if best.map(|(have, _)| depth >= have).unwrap_or(true) {
                best = Some((depth, node));
            }
        }
        cursor = match forest.parent_of(node) {
            crate::mono::Resolved::Known(parent) => parent,
            _ => None,
        };
        guard += 1;
        if guard > 64 {
            break;
        }
    }
    best.map(|(_, node)| node)
}

/// Difference at the coarser length, computed in full and saturated to `i64`.
///
/// Refining a lane appends low digits and does not change this. Widths above
/// 31 bits stay signed: the old `i32` cast kept only the low 32 bits.
fn lane_delta(from: &Lane, to: &Lane) -> i64 {
    let coarse = from.len_bits.min(to.len_bits);
    if coarse == 0 {
        return 0;
    }
    let head = prefix_limbs(to, coarse);
    let tail = prefix_limbs(from, coarse);
    let (negative, magnitude) = saturating_sub(&head, &tail);
    if magnitude.len() > 1 || magnitude.first().copied().unwrap_or(0) > i64::MAX as u64 {
        return if negative { i64::MIN } else { i64::MAX };
    }
    let value = magnitude.first().copied().unwrap_or(0) as i64;
    if negative {
        value.saturating_neg()
    } else {
        value
    }
}

/// Leading `coarse` bits as little-endian `u64` limbs. Bit 0 of the lane is the high bit.
fn prefix_limbs(lane: &Lane, coarse: u16) -> Vec<u64> {
    let width = usize::from(coarse.min(lane.len_bits));
    if width == 0 {
        return vec![0];
    }
    let mut limbs = vec![0u64; width.div_ceil(64)];
    for index in 0..width {
        if lane.bit(index as u16) {
            let from_low = width - 1 - index;
            limbs[from_low / 64] |= 1u64 << (from_low % 64);
        }
    }
    limbs
}

/// `head - tail` as a sign and a little-endian magnitude.
fn saturating_sub(head: &[u64], tail: &[u64]) -> (bool, Vec<u64>) {
    if limb_cmp(head, tail) != std::cmp::Ordering::Less {
        (false, limb_sub(head, tail))
    } else {
        (true, limb_sub(tail, head))
    }
}

fn limb_cmp(left: &[u64], right: &[u64]) -> std::cmp::Ordering {
    let n = left.len().max(right.len());
    for index in (0..n).rev() {
        let l = left.get(index).copied().unwrap_or(0);
        let r = right.get(index).copied().unwrap_or(0);
        if l != r {
            return l.cmp(&r);
        }
    }
    std::cmp::Ordering::Equal
}

fn limb_sub(head: &[u64], tail: &[u64]) -> Vec<u64> {
    let mut out = vec![0u64; head.len().max(tail.len())];
    let mut borrow = false;
    for (index, slot) in out.iter_mut().enumerate() {
        let h = head.get(index).copied().unwrap_or(0);
        let t = tail.get(index).copied().unwrap_or(0);
        let (step, b1) = h.overflowing_sub(t);
        let (step, b2) = step.overflowing_sub(u64::from(borrow));
        *slot = step;
        borrow = b1 || b2;
    }
    while out.len() > 1 && out.last() == Some(&0) {
        out.pop();
    }
    out
}

/// Nodes with a flow, for the reopen test.
pub fn flow_edges(flows: &[FlowVector]) -> BTreeSet<NodeId> {
    flows.iter().map(|flow| flow.edge).collect()
}
